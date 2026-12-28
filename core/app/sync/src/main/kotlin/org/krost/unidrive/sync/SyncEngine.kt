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
import org.krost.unidrive.engine.AuditSink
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
import org.krost.unidrive.sync.model.*
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.StandardCopyOption
import java.nio.file.attribute.BasicFileAttributes
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

// The constructor lists the engine's seams one by one; its baseline entry quoted the whole parameter list, so it is
// suppressed here instead.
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
    // The profile's standing scope (config sync_path). It decides which remote rows
    // state.db tracks; [syncPaths] only decides which actions this run plans. Empty =
    // track the whole drive, so a one-off --sync-path never narrows tracking.
    private val standingScope: List<String> = emptyList(),
    private val syncDirection: SyncDirection = SyncDirection.BIDIRECTIONAL,
    // UD-737: --upload-only is push-additive by default — local deletes do NOT
    // propagate to remote. Set to true to opt back in to legacy "local is
    // source of truth" semantics. No effect outside SyncDirection.UPLOAD.
    private val propagateDeletes: Boolean = false,
    maxDeletePercentage: Int = 50,
    // UD-265: two new axes on the deletion safeguard. maxDeletePercentage stays
    // for back-compat (still trips); these add an absolute cap (catches
    // wide-blast on large drives where any sane percentage is still a
    // catastrophe) and a per-top-level-subtree percentage (catches
    // 100%-of-/Documents/Foo runs that are 0.1% of the whole drive). Either
    // axis tripping aborts apply / warns in dry-run; --force-delete bypasses
    // all three. 0 disables the corresponding check.
    maxDeleteAbsolute: Int = 50,
    maxDeletePerSubtreePercent: Int = 80,
    // #1029: trip when more than half of the tracked rows would be deleted (config max_delete_majority).
    maxDeleteMajority: Boolean = true,
    private val verifyIntegrity: Boolean = false,
    private val providerId: String = "",
    private val useTrash: Boolean = true,
    private val includeShared: Boolean = false,
    private val echoSuppress: ((String) -> Unit)? = null,
    private val echoUnsuppress: ((String) -> Unit)? = null,
    private val placeholder: PlaceholderManager = PlaceholderManager(syncRoot),
    private val trashManager: TrashManager? = null,
    private val trashRetentionDays: Int = 30,
    private val versionManager: VersionManager? = null,
    private val maxVersions: Int = 5,
    private val versionRetentionDays: Int = 90,
    // The engine-level byte-rate cap (config `max_bandwidth_kbps`): one shared budget bounds the AGGREGATE rate of
    // every concurrent transfer the pass dispatches, not each alone. Null = uncapped. The wait the budget adds runs
    // before a transfer takes a permit of the transfer budget ([transferBudget]), so pacing never idles a slot.
    private val maxBandwidthKbps: Int? = null,
    // issue#72: the profile's configured transfer budget (key `max_concurrent_transfers`), or null for the
    // provider's audited cap. Applied at the guard below, clamped to the audited cap: the cap guards provider-side
    // races (Internxt's 2 guards the IV-pinning upload race), so a profile may narrow the budget, never widen it
    // past the audit. `unidrive sync` passes nothing and keeps the audited cap.
    private val maxConcurrentTransfersOverride: Int? = null,
    private val maxConcurrentLargeDownloadsOverride: Int? = null,
    private val fastBootstrap: Boolean = false,
    // UD-113: optional structured audit log of mutations (Download/Upload/Delete/Move/
    // CreateRemoteFolder). Wired from CLI/MCP startup; null in tests that don't need it.
    private val auditLog: org.krost.unidrive.sync.audit.AuditLog? = null,
    // UD-256: operator opt-in for full-tree bidirectional after the profile has been
    // used with --sync-path. When true, the persisted effective_scope is cleared and
    // this run reconciles against the entire cloud (which is what the user wants when
    // they're consciously taking the profile out of scoped mode). When false (the
    // default), a bare bidirectional apply on a profile with non-empty persisted
    // scope is refused with a guidance message — the 2026-05-16 405-cloud-delete
    // incident on inxt_alice_example would have been caught here.
    private val allowFullTreeReconciliation: Boolean = false,
    // UD-264: opt-out for the top-level-never-hydrated guard. When false (default)
    // the engine SKIPS any del-remote action whose top-level cloud folder has
    // never held a hydrated descendant locally — exactly the 2026-05-16 incident
    // shape on `inxt_alice_example`, where state.db indexed 280k entries
    // but no descendant of /Documents/CyberLink/ etc. ever had local_mtime or
    // is_hydrated=1 (the official Internxt client wrote them to cloud; the user
    // never downloaded them through unidrive). When true the guard still logs
    // skipped paths to skipped-ops.jsonl but does NOT drop the action — for the
    // rare case where the operator genuinely wants to purge a never-touched
    // top-level (e.g. final cleanup after rename).
    private val ignoreTopLevelGuard: Boolean = false,
    // The bulk-disappearance corroboration guard of the remote enumeration (RemoteEnumeration.bulkReapGuard). False
    // reaps a bulk disappearance at once. Profile key `bulk_reap_guard`.
    private val bulkReapGuard: Boolean = true,
    // UD-264: sibling of failureLogPath. When non-null and a delete is dropped
    // (or would have been dropped, if ignoreTopLevelGuard=true), append a JSON
    // line: {"ts":"...","action":"del-remote","path":"...","reason":"..."}.
    // Null in tests that don't care about audit output.
    private val skippedOpsLogPath: Path? = null,
    // Streaming reconciliation: when true, the engine runs the local scan
    // first, then drives provider.delta() page-by-page, reconciling each
    // page's own paths via Reconciler.resolveSlice (local changes no page
    // carries are planned once at scan-end). Safe-now actions (DownloadContent,
    // Create*, explicit Move) accumulate into the action list as each page
    // lands; deletion-bearing actions (DeleteLocal, DeleteRemote, RemoveEntry,
    // Conflict×DELETED) buffer until scan-end so detectMissingAfterFullSync still gates them. The
    // executor pipeline (Pass 1 / Pass 2) remains the existing single-list
    // shape — the channel + executor coroutine wiring lands separately.
    // Default false; flipped by the CLI flag + TOML key.
    private val streamingReconciliation: Boolean = false,
    // Root directory for the hydration cache used by the mount front-end (MountEngine
    // ensureHydrated / uploadFromCache, archive#560 U3). Null means resolve via XDG_CACHE_HOME (or ~/.cache).
    // Injected in tests so the cache stays inside the temp directory.
    private val cacheRoot: Path? = null,
    // Per-account namespace for the hydration cache subtree. MUST be unique
    // per profile (use profile.name, not profile.type) so two accounts of the
    // same provider type (e.g. two `onedrive` profiles) don't collide on
    // identical remote paths under one shared cache dir. Distinct from
    // [providerId], which is the provider TYPE used for ProviderRegistry
    // metadata lookups (concurrency cap, capability flags) and must stay the
    // type. Defaults to [providerId] so callers that don't set it keep the
    // pre-existing layout; the CLI sync/daemon paths pass profile.name.
    private val cacheKey: String = providerId,
    // archive#660: the ignore rules of the mount's uploads, read from the hydration cache (rule files, the account's
    // rules, the overridable content defaults). Null = off: the built-in default excludes stay plain exclude
    // patterns, as before.
    private val mountIgnore: org.krost.unidrive.sync.ignore.IgnoreSettings? = null,
    // archive#660: the ignore rules of the mirror's scan and plan, read from the sync root. An ignored path is treated as an
    // excluded one: no upload, no download, no delete on either side. Null = off, as for mountIgnore.
    private val mirrorIgnore: org.krost.unidrive.sync.ignore.IgnoreSettings? = null,
    // Called once after enumerateRemoteIntoState mutates state.db with the set of
    // changed paths (upserted + reaped; full=false), and once after
    // applyScopeTransition reshapes the tracked set (full=true — narrowing untracks
    // rows a mount may still cache and widening re-enumerates from scratch, so the
    // shrink/growth is not expressible as a per-path delta and the whole view must
    // be invalidated). No-op default keeps callers that don't need the signal
    // unaffected. app:cli is the wiring site; keeping this as a plain lambda keeps
    // :app:sync free of :app:hydration (HydrationEvent lives there; checkModuleEdges
    // forbids the edge either way, archive#560 U3). The mount front-end's rescan reports
    // through the same sink (RemoteGather.invalidateView).
    // archive#595: [moved] carries the renames the merge detected (old path -> new path);
    // consumers that only need the paths can ignore it — changedPaths always holds
    // both ends of every move regardless.
    private val viewInvalidationSink: (changedPaths: Set<String>, full: Boolean, moved: List<RemoteMerge.Move>) -> Unit = { _, _, _ -> },
    // archive#301: whether a background hydration upload of [path] is queued or in flight
    // (an open_write returned Ok but its upload has not landed yet). The
    // enumerate-reap consults it before evicting a hydration-cache file, so a
    // queued edit's only copy is never deleted out from under its upload. Wired by
    // app:cli to HydrationImpl.hasUploadSlot (late-bound — the hydration layer is
    // constructed after the engine); the no-op default keeps engine-only callers
    // and tests unaffected.
    private val uploadInFlight: (path: String) -> Boolean = { false },
    // What a client may ask about the enumeration (see enumerationStatus). The daemon's poller
    // records on the same tracker when it tries again after a failure.
    val enumerationTracker: EnumerationTracker = EnumerationTracker(),
    xdgUserDirsOverridesForTest: Map<String, String>? = null,
    // The trash namespace of the profile (its trash_folder_name): the virtual folder that shows what the provider keeps
    // in its trash. The caller that wraps the provider in a ReadOnlyTrashProvider hands the same instance in here, so the
    // wrapper, the guard and this engine's planner all ask one namespace.
    private val trashNamespace: org.krost.unidrive.engine.TrashNamespace = org.krost.unidrive.engine.TrashNamespace(),
    // The read-only views of the profile (Recents, ...): the virtual folders that list items living elsewhere. The caller that
    // wraps the provider in a ReadOnlyTrashProvider hands the same instance in here, so the wrapper and the guard ask one.
    private val viewNamespaces: org.krost.unidrive.engine.ViewNamespaces = org.krost.unidrive.engine.ViewNamespaces.NONE,
    // The backups namespace of the profile: the virtual folder that shows the account's backup devices, off unless the host
    // shows them. The caller that wraps the provider in a ReadOnlyTrashProvider hands the same instance in here.
    private val backupsNamespace: org.krost.unidrive.engine.BackupsNamespace = org.krost.unidrive.engine.BackupsNamespace(),
    // archive#309: whether the file system of the sync root folds case: asked of it by default, a parameter so a test runs the case
    // policy of either file system on any host. Together with the provider's declaration it makes the profile's case
    // policy (caseFolds).
    private val localFoldsCase: Boolean = NameKey.localFoldsCase(syncRoot),
    private val maxPendingAttempts: Int = PendingLocal.MAX_ATTEMPTS,
    // #1319: called once after a pass applied its remote deletes (usage changed) so the daemon can refresh its quota snapshot; no-op default keeps engine-only callers and tests unaffected.
    private val afterRemoteDeletes: suspend () -> Unit = {},
) : MountHost,
    EnumerationEntryPoint {
    private val log = LoggerFactory.getLogger(SyncEngine::class.java)
    private val deleteSafeguards = DeleteSafeguards(maxDeletePercentage, maxDeleteAbsolute, maxDeletePerSubtreePercent, maxDeleteMajority)

    // gkrost/unidrive-cli#394: what the current pass did per phase (the `file_summary` line) and the failed attempts per upload path.
    private val fileTally = FileEventTally()
    private val downloadEventRetries = FileEventTally()

    // gkrost/unidrive-cli#567: the rows of finished transfers are committed off this engine's event loop, a group of
    // concurrent transfers to one commit (see [StateGroupCommit]). Internal for the off-the-loop tests.
    // A var so a virtual-time test can put the commits on its own dispatcher (see [offLoopDispatcher]).
    internal var transferRows = StateGroupCommit(db)

    // Where [offLoop] runs. A virtual-time test sets the test dispatcher: work on a real IO thread looks idle to the test
    // scheduler, which then advances the clock past pacer waits while that work is still running (a timing flake).
    internal var offLoopDispatcher: kotlinx.coroutines.CoroutineDispatcher = Dispatchers.IO

    // The shared token bucket behind [maxBandwidthKbps]: the guard's, one per engine, so every transfer of every dispatch
    // path draws from the same budget, whether it launches in Pass 2, mid-scan on the streaming gather, or on the mount
    // front-end over this engine (gkrost/unidrive-cli#715). A property so a test can drive it with its own clock.
    internal var bandwidth: BandwidthPacer?
        get() = guard.bandwidth
        set(value) {
            guard.bandwidth = value
        }

    // Runs [block] holding a reservation on the bandwidth budget (RemoteOperationGuard.paced): the wait for the line runs
    // while no permit is held. Without a cap this is just the permit.
    private suspend fun <T> paced(
        expectedBytes: Long,
        permits: kotlinx.coroutines.sync.Semaphore,
        block: suspend () -> T,
    ): T = reservedBandwidth(expectedBytes) { permits.withPermit { block() } }

    private suspend fun <T> reservedBandwidth(
        expectedBytes: Long,
        block: suspend () -> T,
    ): T = guard.paced(expectedBytes, block)

    // archive#738: the clock that stamps keep-both conflict copies. Tests pin it; production uses the system clock.
    // A property rather than a constructor parameter, so the constructor's signature stays as it is.
    internal var conflictClock: java.time.Clock = java.time.Clock.systemDefaultZone()

    // gkrost/unidrive-cli#439: the monotonic millisecond clock the Pass 1 commit rule reads. Tests drive it
    // without sleeping. A property for the same reason as [conflictClock].
    internal var pass1CommitClock: () -> Long = { System.nanoTime() / 1_000_000 }

    // #742 finding 6: the row lookup behind the remote_change log lines, batched. A property so a test can count the calls.
    internal var remoteChangeRowLookup: (Collection<String>) -> Map<String, SyncEntry> = { paths -> Reconciler.entriesByPathsChunked(db, paths) }
    // #841 (#742 finding 8): the by-remote-id fallback of [rowsAwaitingContent], batched. A property so a test can count the calls.
    internal var awaitingContentIdLookup: (Collection<String>) -> Map<String, SyncEntry> = { ids -> db.getEntriesByRemoteIds(ids) }
    // #218: the patterns the matcher can build, as every command that reads exclude_patterns takes them.
    private val effectiveExcludePatterns =
        ExcludePatterns.accepted(
            (SyncConfig.DEFAULT_EXCLUDE_PATTERNS + excludePatterns).distinct(),
        )
    // archive#737: the current pass's (unscoped) remote changes, for [CloudCopyProof]: a file this pass
    // reports deleted, or whose path is now a folder, does not count as being in the cloud.
    @Volatile
    private var passRemoteChanges: Map<String, CloudItem> = emptyMap()

    // Set by the first upload of a pass the provider refused because the account's storage is full: the uploads not yet
    // started in this pass are deferred instead of being sent to the same refusal. Reset at the start of every pass.
    @Volatile
    private var uploadsHeldForRemoteSpace = false

    private val standInsLeft = AtomicInteger(0) // 0-byte stand-ins written since the last summary (#1351)

    // Conflict copies this pass's deletes moved aside. A folder delete runs after its children, and the
    // child's row is already tombstoned, so the folder walk cannot see the copy. Cleared at each apply.
    private val editsKeptAside = mutableListOf<String>()

    // False until this pass's listing is published. A rule-file probe before that must not cache "absent".
    @Volatile
    private var remoteListingReady = false

    // gkrost/unidrive-cli#68: whether this pass may download a cloud-only rule file before its plan (not a dry run, not a
    // refresh). Set at the start of each pass.
    @Volatile
    private var ruleFilesBeforePlan = false

    init {
        // archive#737: a local file in the way of a remote folder is replaced only with proof that its bytes
        // are in the cloud. Otherwise PlaceholderManager keeps it as a conflict copy, recorded here.
        placeholder.fileInTheWayGuard = CloudCopyProof(db, provider.hashAlgorithm()) { passRemoteChanges }
        placeholder.onFileKeptAside = { path, copy -> recordFileKeptAside(path, copy) }
        log.info(engineSettingsLine(verifyIntegrity, maxPendingAttempts, maxConcurrentLargeDownloadsOverride))
    }

    // archive#660: the mirror's own rules, read from the sync root (null on a mount profile, whose scan and plan
    // keep the plain exclude patterns, and whose rules the shared core host builds over the hydration cache instead).
    // Built before [coreHost]: the host's guard asks them (as its guardIgnore), exactly as main combined both.
    private val mirrorUploadIgnore: org.krost.unidrive.sync.ignore.UploadIgnore? =
        mirrorIgnore?.let { settings ->
            org.krost.unidrive.sync.ignore.UploadIgnore(
                org.krost.unidrive.sync.ignore.SyncRootIgnoreSource(syncRoot, ::ruleFileNotDownloaded) { !remoteListingReady },
                settings,
            )
        }

    // #265 E2: the profile's shared core — the guard, the gather, the enumeration, the cache layout and the
    // mount's ignore rules — is the EngineCoreHost this engine runs on; the members below delegate to it, and
    // `mountWiring` hands the mount front-end the host's instances. The host's init refreshes the trash and
    // backups namespaces from state.db; the two mirror-only lines above stay here.
    private val coreHost =
        EngineCoreHost(
            provider = provider,
            db = db,
            syncPaths = syncPaths,
            standingScope = standingScope,
            excludePatterns = excludePatterns,
            verifyIntegrity = verifyIntegrity,
            providerId = providerId,
            maxBandwidthKbps = maxBandwidthKbps,
            maxConcurrentTransfersOverride = maxConcurrentTransfersOverride,
            maxConcurrentLargeDownloadsOverride = maxConcurrentLargeDownloadsOverride,
            bulkReapGuard = bulkReapGuard,
            fastBootstrap = fastBootstrap,
            includeShared = includeShared,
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
            auditLog = auditLog?.let(::auditSink),
            onTransferProgress = { path, transferred, total -> reporter.onTransferProgress(path, transferred, total) },
            onScanProgress = { count -> reporter.onScanProgress("remote", count) },
            onWarning = { message -> reporter.onWarning(message) },
            onSkippedOp = { label, path, reason, dryRun -> logSkippedOp(label, path, reason, dryRun) },
            localTopAliases = { buildCanonicalToLocalTopMap(it) },
            localFolderExists = ::isLocalFolderAt,
            matchesGlob = Reconciler::matchesGlob,
            acceptExcludePatterns = ExcludePatterns::accepted,
            log = log,
        )

    // The engine's audit log as the shared core host's [AuditSink].
    private fun auditSink(audit: org.krost.unidrive.sync.audit.AuditLog): AuditSink =
        object : AuditSink {
            override fun emit(
                action: String,
                path: String,
                result: String,
                size: Long?,
                oldHash: String?,
                newHash: String?,
            ) = audit.emit(action = action, path = path, result = result, size = size, oldHash = oldHash, newHash = newHash)
        }

    /**
     * archive#660: the ignore rules of the profile, or null when both [mountIgnore] and [mirrorIgnore] are off. The
     * mount's rules are the shared core host's, built over the hydration cache. The mirror's are read from the sync
     * root: one the cloud holds that is not downloaded yet is downloaded before the plan ([downloadCloudOnlyRuleFiles]);
     * one that cannot be holds its folder back until the sync downloads it.
     */
    val uploadIgnore: org.krost.unidrive.sync.ignore.UploadIgnore?
        get() = coreHost.uploadIgnore ?: mirrorUploadIgnore

    // Same resolution as the mount's remotePathOf: the row's remote path, else the nearest ancestor whose remote
    // path differs from its path plus the local remainder, else the path itself. This module does not call the mount.
    private fun remotePathOf(
        path: String,
        row: SyncEntry,
    ): String {
        row.remotePath?.let { return it }
        val nfc = PathNormalizer.nfc(path)
        val (ancestor, ancestorRemote) = db.remoteAncestor(nfc) ?: return path
        return ancestorRemote + nfc.substring(ancestor.length)
    }

    // archive#660: the mirror's own rules (null on a mount profile, whose scan and plan keep the plain exclude patterns).
    private val mirrorRules: org.krost.unidrive.sync.ignore.UploadIgnore? = uploadIgnore.takeIf { mountIgnore == null }

    // With the mirror's rules on, the built-in defaults are theirs (overridable, `!.git`), as on the mount.
    private val planExcludePatterns =
        if (mirrorRules == null) {
            effectiveExcludePatterns
        } else {
            effectiveExcludePatterns.filterNot { it in SyncConfig.DEFAULT_EXCLUDE_PATTERNS }
        }

    private val scanner =
        LocalScanner(
            syncRoot, db, planExcludePatterns, provider.hashAlgorithm(), syncPaths,
            ignored = mirrorRules?.let { ::ignoredByRules },
        )

    /**
     * archive#660: true when the mirror's rules ignore [path]: the scan and the plan treat it as excluded. A rule file that
     * holds its own folder back (not downloaded yet, unreadable) is not ignored itself: the folder waits for it, so
     * it is synced like any file.
     */
    private fun ignoredByRules(
        path: String,
        isDir: Boolean,
    ): Boolean {
        val v = mirrorRules?.explain(path, isDir) ?: return false
        if (!v.ignored) return false
        return !(v.layer == org.krost.unidrive.sync.ignore.IgnoreLayer.UNREADABLE && v.rule?.source == path.trim('/'))
    }

    /**
     * archive#660: true when the cloud holds the rule file [path] and this computer does not have its bytes: a pending download,
     * a file the listing reports that is not here yet, or (#642) an unchanged local copy older than the listed one (not on UPLOAD).
     */
    private fun ruleFileNotDownloaded(path: String): Boolean {
        val row = db.getEntry(path)
        val listed = passRemoteChanges[path].takeIf { syncDirection != SyncDirection.UPLOAD }
        if (row != null) return !row.isFolder && row.remoteId != null && (!row.isHydrated || staleLocalRuleFile(row, listed, safeResolveLocalOrNull(syncRoot, path)))
        val item = passRemoteChanges[path] ?: return false
        if (item.deleted || item.isFolder) return false
        val local = safeResolveLocalOrNull(syncRoot, path) ?: return false
        return !Files.exists(local)
    }

    // archive#560 U2 / #265 E2: scope, excludes and the transfer budget live in the shared core host's
    // RemoteOperationGuard, shared by the sync pass and the mount front-end (MountEngine, through
    // [mountWiring], archive#560 U3). One daemon-wide semaphore, whatever path the transfers come from;
    // the budget is the profile's `max_concurrent_transfers` narrowed to the provider's audited cap.
    private val guard: org.krost.unidrive.engine.RemoteOperationGuard get() = coreHost.guard

    // Remote paths state.db tracks: the standing scope plus any per-run --sync-path,
    // and the folders leading to them. Empty = the whole drive.
    private val trackScope: List<String> get() = guard.trackScope

    private fun isTracked(remotePath: String): Boolean = guard.isTracked(remotePath)

    // #582: the cloud names already warned about in this engine's life (the warning is once per name, not per sync).
    private val loneSurrogateWarned = java.util.Collections.newSetFromMap(java.util.concurrent.ConcurrentHashMap<String, Boolean>())

    private val perProviderConcurrency: Int get() = guard.maxConcurrentTransfers
    private val transferBudget: kotlinx.coroutines.sync.Semaphore get() = guard.transferBudget

    // archive#115: read once at construction — a locale change requires a daemon
    // restart. Shared by the reconciler (alias detection) and updateRemoteEntries
    // (canonical→real-local reverse map for newly-arrived aliased rows).
    private val xdgUserDirsOverrides: Map<String, String> =
        xdgUserDirsOverridesForTest ?: parseUserDirsFile(
            Paths.get(
                System.getenv("HOME") ?: System.getProperty("user.home"),
                ".config", "user-dirs.dirs",
            ),
        )

    // archive#309: the profile's case policy: names that differ only in case are one name where the provider or the sync
    // root's file system folds case. The shared core host computes it once; the planner and the remote gather decide by it.
    internal val caseFolds: Boolean get() = coreHost.caseFolds

    private val reconciler = Reconciler(
        db, syncRoot, conflictPolicy, conflictOverrides, planExcludePatterns,
        // archive#115: wire real user-dirs.dirs content so the reconciler can map locale-
        // aliased local folder names to their cloud-canonical equivalents.
        xdgUserDirsOverrides = xdgUserDirsOverrides,
        // archive#532: identical edits on both sides are convergence, not a conflict — compare the
        // local file against the remote item with the provider's own content hash. Strict
        // (compare, not verify): a provider without a hash answers "cannot tell" (null), never "same".
        sameContent = { localFile, item -> HashVerifier.compare(localFile, item.hash, provider.hashAlgorithm()) },
    ).also { r ->
        r.foldCase = caseFolds
        r.unappliedRemoteChanges.maxPendingAttempts = maxPendingAttempts
        // archive#660: the mirror's ignore rules, applied wherever the exclude patterns are.
        if (mirrorRules != null) r.isIgnored = ::ignoredByRules
        // archive#503: the local names the last scan refused as an NFC clash, asked by the reconciler's folder walk
        // (a remote folder delete must not take a blocked member with it). Read at call time: the scanner rebuilds
        // its clash set on every scan.
        r.isBlocked = { scanner.isUnderRefusedLocalEntry(it) }
    }

    // Debounce state for remote-change wake hints (Internxt notifications WS).
    // The provider may emit many frames per second during a folder-tree
    // mutation; we coalesce them into one wake by cancelling-and-restarting
    // a single delay job per hint and firing the listener only after the
    // quiet window elapses.
    @Volatile
    private var remoteWakeDebounceJob: kotlinx.coroutines.Job? = null

    // archive#116: set true for the duration of a sync run that actually took the
    // fast-bootstrap branch (cursor adopted with zero enumeration). When true,
    // applyCreateRemoteFolder adopts-on-name-match for a top-level folder whose
    // name already exists on the remote instead of issuing a CreateRemoteFolder
    // that would 409 — the pre-existing cloud tree is invisible to the planner
    // under fast-bootstrap, so the local scanner emits a spurious mkdir for every
    // top-level folder that matches one. Reset at the start of every doSyncOnce.
    // The gather sets it, so the flag lives in RemoteGather (archive#560 U2b).
    private var fastBootstrapActive: Boolean
        get() = remoteGather.fastBootstrapActive
        set(value) {
            remoteGather.fastBootstrapActive = value
        }

    // The remote top-level folder names of the last streamed gather: finalizeStreaming alias-maps with the set the pages used.
    internal var streamedTopLevelNames: Set<String>? = null

    // archive#116: per-run cache of the remote root's direct children indexed by name,
    // populated lazily on the first top-level CreateRemoteFolder while
    // fastBootstrapActive. Null = not yet fetched this run; an empty map = fetched
    // and the root has no folders (or the listing failed — see populateRemoteTopLevel).
    // The mutex serialises the lazy fetch so the concurrent create-folder run
    // (which launches the depth-0 batch in parallel) issues the root listing once.
    private var remoteTopLevelByName: Map<String, CloudItem>? = null
    private val remoteTopLevelMutex = kotlinx.coroutines.sync.Mutex()
    private val implicitFolders = ImplicitFolders() // #575

    // The sync pass keeps its own cursor protocol; #265 is what merges it with RemoteGather's.
    private val cursorState = CursorState(db)
    private val scopeState = ScopeState(db)
    private val scanTimings = ScanTimings(db)
    private val batchedDeletes = BatchedRemoteDeletes(provider, db)

    // archive#560 U2b / #265 E2: the remote gather — delta paging, the scan staging and the cursor, the
    // archive#401 collision rule, the absence sweep, the tracked-scope transition and the commit into
    // sync_entries — is the shared core host's, and so is the mount's enumeration (RemoteEnumeration).
    // The private wrappers below keep the sync pass's call sites as they were.
    private val remoteGather: RemoteGather get() = coreHost.gather

    private val enumeration: RemoteEnumeration get() = coreHost.enumeration

    /**
     * archive#560 U3: what the mount front-end (`MountEngine`, :app:hydration) runs on: the shared core host's
     * guard, gather and enumeration (shared, not copied), its cache layout, its audit log, progress hooks,
     * logger and the late-bound [uploadInFlight] (#265 E2). archive#560 U6: the mount touches no sync root —
     * the sync root, its name rules, its scanner and the mirror's executors stay mirror-only here. The view
     * invalidation reaches [viewInvalidationSink] through the gather's listener, as for the enumeration and
     * the scope transition.
     */
    override val mountWiring: MountWiring get() = coreHost.mountWiring

    private fun markRecentlyUploaded(path: String) = remoteGather.markRecentlyUploaded(path)

    private fun reportGatheredCollisions(
        collisions: Map<String, RemoteGather.CollisionRecord>,
        dryRun: Boolean,
    ): Set<String> = remoteGather.reportCollisions(collisions, dryRun)

    /**
     * The trash and backups namespaces are read-only: an action that would send a write for one of their items to the cloud is dropped
     * (an upload, a delete, a folder, a move), whatever its source: a local edit, a local delete, a file created there.
     * The item is matched by its path, which the namespace owns, and by its id, so that an item whose row still sits at
     * its old place while it moves into the trash does not slip through (a modified file is then moved along by the
     * rename that the same pass plans, and kept; it is not uploaded). Downloads, placeholders, local deletes of what the
     * cloud no longer has and local moves are not writes to the cloud and stay.
     */
    private fun dropWritesToTrash(actions: List<SyncAction>): List<SyncAction> {
        val namespaces = guard.placedNamespaces
        if (namespaces.all { it.rootPath() == null }) return actions
        fun held(
            path: String?,
            remoteId: String?,
        ) = (path != null && guard.isReadOnlyPath(path)) || namespaces.any { it.holdsId(remoteId) }
        // The folders around an item that moves into the namespace, which no row tracks: the shell the engine made around a
        // file it downloaded below a trashed folder. The scan found them as new folders of the user's; they are not.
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
            log.info("{} planned write(s) to the read-only trash or backups dropped, e.g. {}", dropped, first)
        }
        return kept
    }

    private suspend fun gatherRemoteChanges(readOnly: Boolean = false): Map<String, CloudItem> = remoteGather.gather(readOnly = readOnly)

    private fun applyScopeTransition() = remoteGather.applyScopeTransition()

    private fun promotePendingCursor() = remoteGather.promotePendingCursor()

    private fun resolveItemPath(item: CloudItem): CloudItem? = remoteGather.resolveItemPath(item)

    private fun detectMissingAfterFullSync(
        remoteChanges: MutableMap<String, CloudItem>,
        admittedLoserIds: Set<String> = emptySet(),
        gatherStartedAt: Instant,
        unreachableIds: Set<String> = emptySet(),
    ) = remoteGather.detectMissingAfterFullSync(remoteChanges, admittedLoserIds, gatherStartedAt, unreachableIds)

    // archive#401: a path-addressed mutation on a collided path could hit either twin and
    // the action carries no remote id to aim it with. Skip; the action re-plans
    // once the duplicate is resolved in the cloud. Internal for the wrong-twin test.
    internal fun refuseCollidedPath(action: SyncAction): Boolean {
        if (!remoteGather.isCollided(action.path)) return false
        val msg =
            "Not applying ${actionLabel(action)} for ${action.path}: two remote items share this path and " +
                "the action has no remote id to aim at. Resolve the duplicate in the cloud first."
        log.warn(msg)
        reporter.onWarning("Skipped: $msg")
        logSkippedOp(action, "collided_path_no_remote_id", dryRun = false)
        return true
    }

    /**
     * Wire the provider's server-pushed change feed (Internxt's socket.io
     * `NOTIFICATIONS_URL`) into the watch loop. The provider emits one
     * raw hint per observed remote mutation; this method debounces a
     * burst into a single [listener] invocation after a quiet window
     * ([REMOTE_WAKE_DEBOUNCE_MS]) so 50 frame arrivals from one folder-
     * tree change wake the poll loop ONCE instead of 50 times.
     *
     * [scope] owns the debounce coroutine. When [scope] is cancelled
     * (daemon shutdown) any pending debounced fire is dropped.
     *
     * Providers without a push channel inherit the [CloudProvider.onRemoteChangeHint]
     * default no-op; this call is then a registration into a black hole,
     * which is fine.
     */
    suspend fun registerRemoteWakeListener(
        scope: kotlinx.coroutines.CoroutineScope,
        listener: () -> Unit,
    ) {
        provider.onRemoteChangeHint {
            // Cancel any pending debounce and restart. The current hint
            // resets the quiet-window clock; only when the quiet window
            // elapses without a fresh hint do we fire the listener.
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

    /**
     * Resolves the cache file path for a given path within the hydration cache.
     * The mount front-end resolves through it ([MountWiring.cachePathOf], archive#560 U3), as do the
     * enumeration's reap and test fixtures.
     *
     * The result is normalised and always lies inside the profile's cache folder
     * (`<cacheRoot>/unidrive/hydration/<cacheKey>`), the way [safeResolveLocal] keeps local files
     * inside the sync root: a path that would resolve outside it throws [SecurityException]
     * ([org.krost.unidrive.engine.CachePaths.resolveInside]). The verbs answer it with
     * `invalid_path`; the passes over rows skip the row's cache side.
     */
    fun resolveCachePath(path: String): Path = coreHost.resolveCachePath(path)

    // archive#560 U2: the classification lives in :app:engine-core (RemoteErrors), shared with the mount.
    // A delete is idempotent only on the typed signal ([org.krost.unidrive.engine.RemoteErrors.isAlreadyGone]): a bare
    // HTTP 404 on a delete can be a misrouted call, and a tombstoned row never re-emits the delete.
    private fun isAlreadyGone(e: Throwable): Boolean = org.krost.unidrive.engine.RemoteErrors.isAlreadyGone(e)

    // The remote item at [path], or null only when the provider proves it ABSENT; transient failures
    // propagate, never read as absence. The mirror's copy of MountEngine.remoteItemOrNull (archive#560 U3),
    // for the archive#421 move-source probe.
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

    /**
     * One-way remote→state.db refresh for view consumers (the FUSE mount). Reuses the remote
     * gather + state.db upsert, but NEVER scans sync_root, NEVER plans/executes a local→remote
     * delete, and NEVER evaluates the empty-sync_root / max_delete_* guards. Remote-observed
     * deletions flip state.db rows only on a COMPLETE enumeration. Single-flight: an overlapping
     * call returns `skipped = true`. See [RemoteEnumeration] (archive#560 U2b) and
     * docs/dev/specs/mount-view-refresh-design.md.
     *
     * archive#560 U3: the mount front-end (MountEngine) runs the same [RemoteEnumeration]; this entry
     * point stays for the mount-routed `refresh.run` (RefreshRpcHandler, reworked in U4).
     */
    override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult = coreHost.enumerateRemoteIntoState(reset)

    override suspend fun enumerateOrJoin(reset: Boolean): EnumerateResult = coreHost.enumerateOrJoin(reset)

    // Thread confinement (concurrency audit): one sync pass keeps its run state in PLAIN collections —
    // `changes`, `safeAccumulator` and `deferredSlices` in the streaming gather, `appliedCounts` in the
    // apply loop, `remoteTopLevelByName` below. They are safe only because every caller runs a pass
    // inside `runBlocking` (SyncCommand, DaemonCommand) on ONE thread and nothing between switches
    // dispatchers — `Priority` (org.krost.unidrive.http) tags the coroutine context without changing
    // the dispatcher it runs on. Running a pass on a multi-thread dispatcher would race them silently;
    // a new entry point must either keep that confinement or move these collections to concurrent ones.
    open suspend fun syncOnce(
        dryRun: Boolean = false,
        forceDelete: Boolean = false,
        // UD-254: classifies WHY a sync pass started so post-incident log review
        // can separate a normal watch poll from e.g. a rescan-after-retry burst.
        reason: SyncReason = SyncReason.MANUAL,
        // UD-236: refresh-mode cut. Run Gather + Reconcile + Pass 1 (placeholder
        // ops, deletes, moves, mkdirs — all metadata) and SKIP Pass 2 (the actual
        // byte transfers). Pending transfers persist as remoteId=null (upload
        // pending) or isHydrated=false (download pending) DB rows that the next
        // sync — or a follow-up `unidrive apply` — picks up via the UD-225/UD-901
        // recovery loops in Reconciler.reconcile.
        //
        // pending_cursor is NOT promoted to delta_cursor when transfers are
        // skipped — apply will do the promotion when the bytes actually move.
        skipTransfers: Boolean = false,
        // UD-236: apply-mode cut. SKIP the remote Gather phase (no provider.delta()
        // call). Local scan still runs (cheap; catches local edits made since the
        // previous refresh). The recovery loops in Reconciler emit actions for
        // any unhydrated / no-remoteId DB rows from the prior refresh — apply's
        // reason for being is to drain those.
        skipRemoteGather: Boolean = false,
    ) {
        if (!dryRun) withContext(Dispatchers.IO) { StalePartialSweep.sweepOnce(syncRoot) { db.getEntryByRemoteId(it) != null } } // #845
        // A dry-run must never change real state. The engine writes to its database in many places (row
        // upserts, cursor bookkeeping, scan checkpoints, scanner pre-writes), so purity is guaranteed by
        // construction: the caller hands a dry-run a disposable database (StateDatabase.snapshotOf).
        require(!dryRun || db.isDisposable) {
            "A dry-run needs a disposable StateDatabase (StateDatabase.snapshotOf) so it cannot change the real state."
        }
        // UD-254: short random scan id pushed into MDC so every DEBUG/WARN line
        // emitted inside this pass inherits it (e.g. InternxtProvider's
        // "Scanning files: N"). A single grep "scan=<id>" gives the slice
        // belonging to one sync pass.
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
                // The pass gathers outside the enumeration and writes the cursor and the listing figures the
                // enumeration's status tells; that status is answered from what its last attempt left.
                enumeration.settleStatus()
                val duration = System.currentTimeMillis() - startTime
                log.info("Scan ended scan={} reason={} duration={}ms", scanId, reason, duration)
                FileEvents.summary(scanId, fileTally)
            }
        }
    }

    /**
     * Runs [block] with [scanId] as the `scan` MDC key. A daemon's pass runs in a coroutine that carries [PerScanMdc] (or
     * an MDCContext), and a bare MDC.put would be gone after the first suspension: the id goes into an MDCContext for the
     * pass instead (gkrost/unidrive-cli#1121: the daemon's build and profile are logback properties, not MDC keys, so
     * that map holds the scan alone). Without either (`unidrive sync`, which dropped MDCContext for its cost, UD-254a)
     * the id goes into the thread's MDC as before, and the prior value comes back afterwards.
     */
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

    private suspend fun doSyncOnce(
        dryRun: Boolean,
        forceDelete: Boolean,
        @Suppress("UNUSED_PARAMETER") scanId: String,
        reason: SyncReason,
        startTime: Long,
        skipTransfers: Boolean = false,
        skipRemoteGather: Boolean = false,
    ) {
        // archive#116: reset the per-run fast-bootstrap adopt state. gatherRemoteChanges
        // flips fastBootstrapActive on only when the bootstrap branch is actually
        // taken; the apply loop reads it to adopt-on-name-match top-level folders.
        fastBootstrapActive = false
        remoteTopLevelByName = null
        remoteListingReady = false
        ruleFilesBeforePlan = !dryRun && !skipTransfers
        // The last pass's apply may have moved rows out of the trash namespace (a restored folder takes the rows below
        // it along): read it again before this pass plans, or their ids stay refused for one more pass.
        trashNamespace.refresh(db)
        backupsNamespace.refresh(db)
        // archive#660: a rule file edited, added or removed since the last pass applies to this one.
        mirrorRules?.revalidate()
        val downloaded = AtomicInteger(0)
        val uploaded = AtomicInteger(0)
        val conflicts = AtomicInteger(0)
        // Lifted up from Pass 2 so the streaming-reconciliation gather can
        // dispatch transfers concurrently with the scan and share the same
        // failure counter + auth-failure latch. On the non-streaming path
        // only Pass 2 increments them, so the move is behaviour-preserving.
        val transferFailures = AtomicInteger(0)
        uploadsHeldForRemoteSpace = false
        val authFailure =
            java.util.concurrent.atomic
                .AtomicReference<AuthenticationException?>(null)
        // Paths the streaming-gather executor already dispatched. Pass 2
        // skips them so a Download/Upload doesn't fire twice (waste of an
        // API round-trip + potential file-locked-by-prior-write race on
        // Windows). Concurrent set: producer is the streaming executor,
        // consumer is Pass 2's launch loop.
        val executedPaths =
            java.util.concurrent.ConcurrentHashMap
                .newKeySet<String>()
        // UD-263: the per-provider transfer budget is a construction-time field
        // ([transferBudget]) shared with the hydration upload path via
        // [withTransferPermit] — one daemon-wide cap, not one per sync pass.
        // The per-provider audit values (docs/providers/<id>-robustness.md §5
        // → ProviderMetadata) still drive the cap.
        val transferSemaphore = transferBudget

        // UD-299: detect sync_root drift between runs. state.db is per-profile
        // (not per-(profile, sync_root)), so editing sync_root in config.toml
        // leaves the DB indexing the old tree. Every absent old-root path then
        // becomes a DeleteRemote in the next plan. Refuse to run when the
        // stored sync_root differs from the current one — `--reset` is the
        // bypass (it wipes state.db, so the next run records the new root).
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

        // UD-256: scope-persistence guard against the 2026-05-16 delete-the-cloud-by-bidirectional-on-partial-local
        // pattern. A profile that has ever been operated with `--sync-path` accumulates a persisted `effective_scope`
        // (sync_state key, TAB-separated list of normalised paths). On every run:
        //  - If `syncPaths` is non-empty this run: UNION them into the persisted scope (whether the scope was
        //    previously empty or not). The run proceeds with the runtime scope filter as before.
        //  - If `syncPaths` is empty and the persisted scope is non-empty and the run is bidirectional-apply: REFUSE
        //    unless --full-tree was passed. The reconciler would otherwise treat every cloud path outside the
        //    persisted scope as "user-deleted-locally" and propagate DELETE.
        //  - If `--full-tree` was passed: clear the persisted scope (the user is consciously taking the profile out
        //    of scoped mode) and proceed.
        //  - Dry-run is allowed-with-warning, not refused, so the operator can inspect what a `--full-tree` would do
        //    without an unrecoverable commitment.
        //  - Upload-only and download-only are not refused — UD-737 already blocks delete propagation in those
        //    modes, so the catastrophe pattern can't trigger from the directions alone.
        // UD-256 / PR archive#45 review (Codex P1): **never mutate effective_scope in dry-run.** Dry-run is
        // contractually side-effect-free (see UD-738's in-memory-shadow handling of `--reset --dry-run`). Earlier
        // versions of this block wrote to sync_state unconditionally — so a `--full-tree --dry-run` preview would
        // permanently clear the guard, and a subsequent bare bidirectional apply on the same partial local tree
        // would no longer be refused. Same hazard applied to `--sync-path X --dry-run`: previewing a scope addition
        // silently committed it. Both writes are now gated on `!dryRun`. The refusal / warning branches are pure
        // reads and stay structured as before.
        // archive#395: a per-run --sync-path outside the standing scope is tracked for this run only; the next
        // run without the flag untracks those rows again (the local files stay). Intentional, so say it.
        if (standingScope.isNotEmpty()) {
            val standing = SyncScope.normalize(standingScope)
            val outside = SyncScope.normalize(syncPaths).filter { !SyncScope.contains(it, standing) }
            if (outside.isNotEmpty()) {
                log.info(
                    "Sync path {} lies outside the standing scope {}: tracked for this run only; " +
                        "the next run without it stops tracking those rows (local files stay)",
                    outside,
                    standing,
                )
            }
        }
        val priorScope = loadEffectiveScope()
        // archive#532: a refresh (skipTransfers) of a profile that has a persisted scope but no
        // runtime syncPaths continues WITHIN the persisted scope instead of being refused
        // below: refresh plans the boundary the profile has been operating on, so
        // out-of-scope paths stay invisible to the reconciler exactly as under
        // --sync-path. A refresh never widens or clears the persisted scope — it only
        // reads it. A plain sync keeps the refusal (its un-scoped bidirectional apply is
        // the catastrophe pattern the guard exists for).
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
                log.info(
                    "UD-256: persisting effective_scope += {} (now {} entry/entries)",
                    syncPaths,
                    unioned.size,
                )
                scopeState.setEffectiveScope(unioned.joinToString("\t"))
            } else if (unioned.size != priorScope.size && dryRun) {
                log.info(
                    "UD-256: --dry-run with new --sync-path {} — would extend effective_scope to {} entries (not persisted)",
                    syncPaths,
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

        // UD-297: empty-local + populated-DB sanity check. Catches the wrong-sync_root case (user pointed at an empty
        // directory while the state DB knows about thousands of remote entries) before the reconciler turns it into a
        // wall of del-remote actions. Fires in dry-run too — that's where the user is most likely to notice and the
        // system has the least to lose by being loud.
        // Gate on the HYDRATED entry count, not the total. A state.db populated by previous failed gather passes
        // (Internxt "dance" pattern: many delta walks, no successful downloads) is full of unhydrated rows that
        // represent cloud-side items the user still needs to download — refusing to run there blocks the UD-225
        // recovery loop from doing its job. The original concern (mass DeleteRemote when sync_root is mis-pointed)
        // only applies when hydrated entries are missing locally; the Reconciler rewrites unhydrated-FILE DELETED
        // localChanges into DownloadContent via its UD-225a recovery downgrade, and drops DeleteRemote actions for
        // unhydrated-FOLDER rows in a post-detectMoves filter, so the only way DeleteRemote reaches the apply phase
        // is via hydrated rows. Live repro 2026-05-20: 171 386 file rows all is_hydrated=0, sync_root empty, old
        // guard refused with a misleading "--force-delete" hint that would have catastrophically wiped the cloud side.
        // archive#137: --download-only is exempt. In download-only mode the destructive local→remote-delete direction
        // is already gated by the direction filter, so the mis-pointed-sync_root mass-delete risk does NOT apply. A
        // download-only user who intentionally wiped local and wants the cloud copy back (a legitimate rehydrate)
        // must not be blocked here.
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

        // archive#137: create sync_root only after the guard — an aborted (guard-fired)
        // run must not leave an empty sync_root dir behind.
        if (dryRun) {
            if (!Files.exists(syncRoot)) {
                reporter.onWarning("Dry-run: sync_root '$syncRoot' does not exist; a real run would create it")
            }
        } else {
            java.nio.file.Files.createDirectories(syncRoot)
        }

        applyScopeTransition()

        // UD-747 (UD-744 slice): pass the previous run's wall-clock seconds
        // for each phase to the reporter so the heartbeat can render a
        // bucketed ETA. First-run / `--reset` scans simply have no key in
        // sync_state and the reporter falls back to throughput-only output.
        // UD-748: also pass the previous run's *final item count* for each
        // phase so the bucket helper can use progress-fraction extrapolation
        // when the current run is faster/slower than last time.
        scanTimings.remoteSecs?.let {
            reporter.onScanHistoricalHint("remote", it)
        }
        scanTimings.remoteCount?.let {
            reporter.onScanCountHint("remote", it)
        }
        // Surface the cursor THIS scan will filter on, plus whether the prior
        // gather that produced it ran clean. delta_cursor is the active filter
        // (null on first sync / `--reset`); pending_cursor_complete=false means
        // a prior incomplete pass left the cursor pinned at its older value.
        reporter.onScanCursorHint(
            phase = "remote",
            cursor = cursorState.deltaCursor?.ifBlank { null },
            complete = cursorState.pendingComplete.strict ?: true,
        )
        // Remote-shrink guard inputs (sync path only): snapshot the pre-gather
        // tracked-row baseline and whether this pass is expected to be a full
        // enumeration (delta_cursor unset, matching gatherRemoteChanges). The
        // actual verdict — which a 410 cursor-expiry recovery can upgrade inside
        // the gather — is read back after the gather below.
        val preGatherTrackedRows = db.getEntryCount()
        val fullEnumerationExpected =
            cursorState.deltaCursor.isNullOrEmpty() || provider.deltaIsFullListing ||
                db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        // A full enumeration against an established baseline must run NON-streaming
        // so the remote-shrink guard can abort before any transfer is dispatched —
        // the streaming gather dispatches safe-now uploads/downloads mid-scan, which
        // would otherwise execute before a partial listing is detected.
        val shrinkGateMayApply = fullEnumerationExpected && preGatherTrackedRows >= ENUM_TRUST_MIN_BASELINE
        val remotePhaseStart = System.currentTimeMillis()
        reporter.onScanProgress("remote", 0)
        // Streaming reconciliation reorders the phases: local scan first,
        // then per-page remote gather reconciles each page against the
        // full local map (spec §1 decision 1 — "Local scan completes
        // before streaming remote loop starts"). The mirror's rules are the
        // exception: the scan waits until this pass's listing is visible, so a
        // cloud-only rule file holds its folder back on the same pass. The
        // non-streaming path keeps the historical remote-then-local order.
        val localChangesForStreaming: Map<String, ChangeState>?
        val streamingActions: List<SyncAction>?
        val allRemoteChanges: Map<String, CloudItem>
        // A dry-run always takes the accumulate-then-reconcile path: streaming dispatches transfers from
        // inside the gather, which a preview must never do.
        val streamingViable = streamingReconciliation && !skipRemoteGather && !shrinkGateMayApply
        // The mirror's rules ask whether the cloud holds a rule file this computer does not. On a streaming
        // pass that question is asked by the local scan, which otherwise runs before the listing exists and
        // would cache "no rule file" for the whole pass. Hold the scan until the listing is published.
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
                scanner.scan { count ->
                    reporter.onScanProgress("local", count)
                }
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
                allRemoteChanges.filterKeys { SyncScope.contains(it, runScope) }
            } else {
                allRemoteChanges
            }
        reporter.onScanProgress("remote", remoteChanges.size)
        logRemoteChangeEvents(remoteChanges, remoteChangeRowLookup, fileTally)
        // UD-747 / UD-748: persist the wall-clock + final count for next
        // run's ETA computation.
        val remoteScanSecs = (System.currentTimeMillis() - remotePhaseStart) / 1000
        scanTimings.recordRemote(remoteScanSecs, remoteChanges.size)

        // Remote-shrink guard: abort a full, unscoped enumeration that observed far
        // fewer live remote items than the pre-gather baseline — a partial listing
        // (flaky provider, swallowed transient errors) that would otherwise plan
        // spurious mass uploads/deletes (and --force-delete would apply them).
        // Uses the gather's ACTUAL full-enumeration verdict (a 410 cursor-expiry
        // recovery upgrades an incremental pass to a full re-enumeration inside the
        // gather), falling back to the pre-gather expectation. allRemoteChanges is
        // the unscoped gather result; remoteChanges may be syncPath-filtered.
        // skipRemoteGather (apply mode) has no fresh listing to judge.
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
        // Keep the recovery latch set until a complete full listing passes the
        // remote-shrink guard. The gather itself cannot know whether a smaller
        // inventory is trustworthy; clearing here prevents falling back to the
        // cursor that could have hidden the skipped paths. The mount's enumeration
        // makes the same decision through the same function.
        remoteGather.settleRecoveryLatch(
            scoped = runScope.isNotEmpty() || skipRemoteGather,
            shrinkWarning = remoteShrink?.message,
            fullListingFallback = fullEnumerationExpected,
        )

        // Streaming-reconciliation auto-flip: after the first successful
        // streaming scan, persist the sentinel so subsequent runs default to
        // streaming without re-opting via CLI/TOML. "Successful" here means
        // the streaming path ran AND the gather reported all pages complete
        // (pending_cursor_complete=true, written by the just-completed gather).
        // CLI/TOML override always wins on the next launch — the sentinel
        // sits at the lowest tier of [SyncConfig.resolveStreamingReconciliation].
        if (streamingReconciliation && !skipRemoteGather &&
            cursorState.pendingComplete.ignoringCase == true
        ) {
            db.setSyncState(SyncConfig.STREAMING_RECONCILIATION_SENTINEL_KEY, "true")
        }

        // Streaming captured these above so the per-page reconcile could see them; non-streaming runs the
        // scan here, after the listing is published, on the historical order.
        val localChanges: Map<String, ChangeState> = localChangesForStreaming ?: scanLocalNow()

        // UD-240g: pass reporter so the phase emits a
        // heartbeat instead of going silent for many seconds on big first-syncs;
        // UD-901a: pass syncPath so the recovery loops respect scope and don't
        // resurrect orphans outside the user's requested subtree).
        //
        // Streaming reconciliation already ran resolveSlice per page; finalize against the streamed safe-now +
        // deferred actions and the local changes no page carried, so the recovery loops, case-collision
        // detection, move detection, and final sort run exactly once against the full action set.
        // archive#200(b) completeness gate: an incomplete full inventory cannot tell a genuinely new local path from an
        // un-enumerated one, nor prove a deleted one remote-absent; the Reconciler defers both until it is complete.
        val enumerationComplete =
            skipRemoteGather || (cursorState.pendingComplete.strict ?: true)
        val reconciledActionsAll =
            if (streamingActions != null) {
                reconciler.finalizeStreaming(streamingActions, remoteChanges, localChanges, runScope,
                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                    enumerationComplete = enumerationComplete,
                    stableRemoteTopLevelNames = streamedTopLevelNames)
            } else {
                reconciler.reconcile(remoteChanges, localChanges, reporter, runScope,
                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                    enumerationComplete = enumerationComplete)
            }
        StaleTombstoneSweep(db, log).afterPass(reconciler.ignoredTombstones, dryRun, cursorState)
        // gkrost/unidrive-cli#582: a cloud item whose name holds a lone UTF-16 surrogate cannot be a local name, and no store
        // keeps it as it is. It is skipped with one warning, the way the scan skips such a name locally: nothing is
        // downloaded or created for it and no failed action is counted. The cloud copy is left alone.
        val reconciledActionsNamed =
            reconciledActionsAll.filterNot { a ->
                val issue = loneSurrogatePathIssue(a.path) ?: return@filterNot false
                if (loneSurrogateWarned.add(a.path)) LogPath.warn(log, "Skipping cloud item {}: {}", LogPath.hashed(a.path), LogPath.atDebug(issue))
                true
            }
        // archive#503 review: a name the local scan refused as an NFC clash (archive#491) is out of sync in BOTH directions. The scan
        // reports no change for it, so without this a remote edit of the cloud copy would be planned as a download that
        // overwrites the local member with that name (and a local edit of it would be lost). Nothing is planned for it.
        val reconciledActions =
            if (scanner.nfcCollisionKeys.isEmpty() && scanner.skippedEntryKeys.isEmpty()) {
                reconciledActionsNamed
            } else {
                // gkrost/unidrive-cli#582/#583: the same for a local entry the scan refused for its name or as a link to a
                // folder: not seen is not gone, so no del-local and no adopt is planned for it either.
                reconciledActionsNamed.filterNot { a ->
                    scanner.isUnderRefusedLocalEntry(a.path) ||
                        (a is SyncAction.MoveRemote && scanner.isUnderRefusedLocalEntry(a.fromPath)) ||
                        (a is SyncAction.MoveLocal && scanner.isUnderRefusedLocalEntry(a.fromPath))
                }.also { kept -> if (kept.size < reconciledActionsNamed.size) log.warn("#503/#582/#583: {} planned action(s) under refused local entries skipped", reconciledActionsNamed.size - kept.size) }
            }
        logUnhydratedFolderSkips(dryRun)
        val reconciledActionsWritable = dropWritesToTrash(reconciledActions)

        // archive#1043: the merge records the cloud's new hash, size and modified time on the row before any action runs.
        // A hydrated row whose file still holds the old bytes must not say "in sync" with them: a download that
        // is skipped (refresh), cancelled, refused or cut short by the process dying is not planned again (the
        // delta is not delivered twice), and the next local edit would go up over the newer cloud version.
        // Such a row waits for its content, as a failed download leaves it; the download that completes writes
        // the row hydrated again.
        val awaitingContent = rowsAwaitingContent(reconciledActionsWritable)
        db.batch {
            // #582: a lone-surrogate name would be stored as another name ('?'), so no row is kept for it.
            updateRemoteEntries(allRemoteChanges.filterKeys { isTracked(it) && loneSurrogatePathIssue(it) == null })
            markAwaitingContent(awaitingContent)
        }

        // UD-264: top-level-never-hydrated guard. For every DeleteRemote action,
        // check whether *any* descendant under the action's top-level cloud
        // folder has ever been hydrated locally (is_hydrated=1 OR local_mtime
        // IS NOT NULL). If not, the top-level has never been touched by this
        // unidrive install — propagating deletes outward would mirror the
        // 2026-05-16 incident shape, where state.db indexed 280k entries via
        // delta but no descendant of /Documents/CyberLink/, /.userhome/win11/
        // etc. ever held a hydrated local row (the user used the official
        // Internxt client to write them to cloud; unidrive only ever saw them
        // through delta). forceDelete bypasses; --ignore-top-level-guard logs
        // but does not skip. Skipped paths are appended to skipped-ops.jsonl
        // for post-mortem visibility.
        val allActions =
            if (forceDelete) {
                reconciledActionsWritable
            } else {
                applyTopLevelHydrationGuard(reconciledActionsWritable, dryRun)
            }

        var actions =
            when (syncDirection) {
                SyncDirection.UPLOAD ->
                    allActions.filter {
                        // UD-737: DeleteRemote only flows in upload-direction
                        // when --propagate-deletes is explicitly set. The flag
                        // name `--upload-only` reads as a one-way uploader,
                        // and the default is push-additive: only Upload /
                        // CreateRemoteFolder / MoveRemote land on remote.
                        it is SyncAction.Upload ||
                            (propagateDeletes && it is SyncAction.DeleteRemote) ||
                            it is SyncAction.CreateRemoteFolder ||
                            it is SyncAction.MoveRemote ||
                            it is SyncAction.Conflict ||
                            it is SyncAction.RemoveEntry
                    }
                SyncDirection.DOWNLOAD ->
                    allActions.filter {
                        it is SyncAction.CreatePlaceholder ||
                            it is SyncAction.UpdatePlaceholder ||
                            it is SyncAction.DownloadContent ||
                            it is SyncAction.DeleteLocal ||
                            it is SyncAction.MoveLocal ||
                            it is SyncAction.Conflict ||
                            it is SyncAction.RemoveEntry
                    }
                SyncDirection.BIDIRECTIONAL -> allActions
            }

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

        if (actions.isEmpty()) {
            // UD-260: promote pending cursor (best-effort semantic on incomplete gathers: see promotePendingCursor).
            promotePendingCursor()
            val duration = System.currentTimeMillis() - startTime
            reporter.onSyncComplete(0, 0, 0, duration)
            return
        }

        // UD-298: legacy whole-inventory percentage check. Still in place for back-compat — preserves the same
        // threshold name and behaviour that operators have come to rely on. Evaluates in dry-run as a warning (UD-298
        // reframe) and throws otherwise.
        // UD-265: two additional axes on top of the legacy check.
        //   1) maxDeleteAbsolute (default 50): trips on any run planning > N deletes, regardless of inventory size.
        //      Catches "wide blast" runs on large drives where 0.14 % of 280k entries (the 2026-05-16 incident: 405
        //      deletes) is still a catastrophe.
        //   2) maxDeletePerSubtreePercent (default 80): trips when any single top-level cloud folder affected by
        //      deletes has > N% of its tracked entries marked for deletion. Catches "delete 100 % of
        //      /Documents/CyberLink/" runs that are tiny fractions of the whole drive but catastrophic within their
        //      subtree.
        //   3) maxDeleteMajority (default on): more than half of the tracked rows would be deleted, two deletes at
        //      least (#1029).
        // Any single axis tripping aborts apply / warns in dry-run. forceDelete bypasses all four. 0 disables the
        // corresponding axis.
        // archive#108: under a long-running daemon (`sync --watch`), a tripped safeguard must NOT abort the whole
        // cycle. The throw is caught by the watch loop, which then retries the same failing cycle forever (exponential
        // backoff) and never makes progress on uploads/downloads either — the daemon "stays failed". So in daemon mode
        // (BOOT/WATCH_POLL) we DEFER the deletes (drop them this cycle, below) + warn + continue; one-shot `unidrive
        // sync` (MANUAL) keeps the hard throw so an operator sees it and can re-run with --force-delete. A transient
        // cause (e.g. an incomplete Internxt enumeration) clears on a later cycle; a genuine bulk delete simply waits
        // for explicit operator confirmation.
        var deferDeletes = false
        if (!forceDelete) {
            val daemonMode = reason == SyncReason.WATCH_POLL || reason == SyncReason.BOOT
            // #267: each trip is a typed SafeguardTripped; the reporter or the exception renders the text.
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

        // archive#108: drop the planned deletes for this cycle when a daemon-mode
        // safeguard tripped. The apply pass derives sequentialActions from
        // `actions`, so removing them here keeps uploads/downloads/creates
        // flowing; the deletes are re-evaluated on the next sync.
        if (deferDeletes) actions = withoutDeferredDeletes(actions)

        if (dryRun) {
            val counts =
                tallyDryRun(actions, ::actionLabel, downloaded, uploaded, conflicts) { index, label, action ->
                    reporter.onActionProgress(index, actions.size, label, displayPath(action))
                }
            // UD-260: promote pending cursor (best-effort semantic on incomplete gathers: see promotePendingCursor).
            promotePendingCursor()
            val duration = System.currentTimeMillis() - startTime
            reporter.onSyncComplete(downloaded.get(), uploaded.get(), conflicts.get(), duration, counts)
            return
        }

        // One budget with the streaming-gather executor and Pass 2 (UD-263 above); the per-provider audit values still drive the cap.
        log.info(
            "Pass 2 transfer semaphore: provider={} maxConcurrentTransfers={}",
            providerId.ifBlank { "<unknown>" },
            perProviderConcurrency,
        )

        var consecutiveFailures = 0
        val completedActions = AtomicInteger(0)
        // UD-745: count of Pass 1 actions that hit a non-recoverable failure
        // (mkdir/move/delete/conflict). Combined with `transferFailures`
        // below for the headline `failed` count in onSyncComplete.
        val passOneFailures = AtomicInteger(0)
        // Pass 1 actions that were applied (mkdir, delete, move, ...), by label, for the sync summary;
        // transfers are reported through the downloaded/uploaded counts.
        val appliedCounts = java.util.concurrent.ConcurrentHashMap<String, Int>()
        // archive#419: paths this pass has already deleted on the remote, so the empty-directory
        // reaper below leaves them alone instead of re-probing a folder it just trashed.
        val remoteDeletedPaths = mutableSetOf<String>()
        // archive#421: source paths of remote moves that failed this pass. The reconciler orders every
        // folder delete after the moves out of that folder; a remote delete must also not run when
        // such a move failed, or it would trash the folder together with the file the move left in it.
        val failedMoveSources = mutableListOf<String>()

        // Batched into one SQLite transaction — avoids one fsync per action.
        // Wrap in Priority.Foreground so the provider's throttle coordinator
        // gates the corresponding Drive REST calls in the foreground lane and
        // any concurrent background scan traffic yields.
        // #742 finding 5: the Pass 1 actions whose apply moves bytes (a conflict resolution, a placeholder that downloads)
        // run in Pass 2 with the transfers, paced and under a transfer permit; a refresh (skipTransfers) moves none of them.
        val bytesInPassTwo = actions.filterTo(HashSet()) { movesBytesInPassTwo(it) }
        val sequentialActions =
            topologicalApplyOrder(
                actions.filter {
                    it !is SyncAction.DownloadContent && it !is SyncAction.Upload && it !in bytesInPassTwo
                },
            )
        implicitFolders.plan(provider, actions, skipTransfers)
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
                while (idx < sequentialActions.size) {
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
                        // UD-253: include exception class + full stack for auth failures.
                        // UD-203: append `requestId=<id>` when the provider's exception
                        // carries one, so the ERROR log line points at a Graph / S3 /
                        // Internxt support trace.
                        log.error(
                            "Authentication failed, stopping sync: {}: {}{}",
                            e.javaClass.simpleName,
                            e.message,
                            org.krost.unidrive.requestIdSuffix(e),
                            e,
                        )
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
                        // UD-248: previously, hitting 3 consecutive action failures
                        // threw ProviderException which tore down the whole pass and
                        // made the watch loop restart syncOnce (re-enumerating the
                        // entire remote tree — expensive for 22k-file profiles).
                        // Now we skip the failing action and continue with the rest.
                        // The watch loop's own cycle-failure backoff handles the
                        // truly-broken case (every action fails → next cycle delays
                        // longer). Catastrophic outage still trips at
                        // CONSECUTIVE_SYNC_FAILURE_HARD_CAP, far above the 3-in-a-row
                        // threshold that was firing on transient provider 500s.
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

        // UD-236: refresh-mode short-circuit. Pass 1 (metadata) is done; transfers
        // remain pending in the DB as remoteId=null / isHydrated=false rows. The
        // pending_cursor stays unpromoted so the next `apply` (or `sync`) finalises.
        if (skipTransfers) {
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
                    // Streaming-gather executor may have already dispatched
                    // this transfer mid-scan; skip the second dispatch so we
                    // don't redo the API round-trip or hit a Windows
                    // file-locked-by-prior-write race.
                    if (action.path in executedPaths) continue
                    when (action) {
                        is SyncAction.DownloadContent, is SyncAction.Upload, in bytesInPassTwo -> {
                            workers.launch {
                                withContext(Priority.Foreground) {
                                    // Reserve the shared budget first: the wait for this transfer's line
                                    // slot runs while no permit is held (see [BandwidthPacer]).
                                    paced(transferBytes(action), transferSemaphore) {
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

        // Promote unconditionally. The original gate was `transferFailures == 0`,
        // which protected against "cursor advances past a failed download and the
        // item is never re-seen by future deltas". That concern is now handled by
        // the UD-225 / UD-901 recovery loops in Reconciler.reconcile, which scan
        // db.getAllEntries() every pass and synthesise DownloadContent for any
        // isHydrated=false row and Upload for any remoteId=null row that no live
        // action already covers.
        //
        // Holding the cursor on transfer failures looked safe in isolation but
        // produced an inescapable first-sync loop on busy drives: a 200 k-item
        // gather is essentially guaranteed to have *some* transient transfer
        // failure (Internxt 503s, network blips, partial uploads), so every run
        // ended with the cursor pinned at null → next run re-enumerated from
        // scratch → same outcome. Live repro 2026-05-20 def535f1: 14.8 h scan,
        // 218 k items, pending_cursor written, delta_cursor never set; the
        // following run did the full enum again.
        //
        // archive#108/P1 (PR archive#241 review): when a daemon-mode safeguard trip deferred the planned
        // deletes this cycle, do NOT advance the cursor. A DeleteLocal driven by a remote
        // tombstone is consumed from the delta exactly once; if the cursor moved past it, an
        // incremental delta would not resend it and the unchanged local+DB row would not
        // re-plan it — silently stranding the local copy and making the "wait for operator
        // --force-delete" path impossible. Holding the cursor lets the tombstones replay
        // until the divergence clears or drops back under the cap. (DeleteRemote re-derives
        // from the local scan every cycle regardless, so it is unaffected either way.)
        //
        // A failed DeleteLocal, MoveLocal, or folder CreatePlaceholder is not a reason to hold
        // the cursor. The row keeps a pending_local mark and the next reconcile retries that one
        // action. deferDeletes stays the only hold.
        if (deferDeletes) {
            log.warn("#108: holding delta cursor this cycle (deletes deferred); tombstones replay next sync")
        } else {
            promotePendingCursor()
        }

        // Reap remote directories emptied by this pass's file deletions (why, and how safely: [reapEmptyRemoteDirs]).
        implicitFolders.keepEmptied(provider, actions, db, placeholder)
        reapEmptyRemoteDirs(actions, remoteDeletedPaths)

        val duration = System.currentTimeMillis() - startTime
        standInsLeft.getAndSet(0).takeIf { it > 0 }?.let { appliedCounts.merge("stand-in", it, Int::plus) }
        reporter.onSyncComplete(
            downloaded.get(),
            uploaded.get(),
            conflicts.get(),
            duration,
            actionCounts = appliedCounts,
            failed = passOneFailures.get() + transferFailures.get(),
        )
    }

    /**
     * Delete remote directories emptied by this pass's remote file deletions.
     *
     * The reconciler skips DeleteRemote for never-hydrated folder rows (a guard
     * against the accidental mass-deletion of remote folders the user never saw
     * locally). A side effect: when the FILES inside a remote folder are deleted,
     * the now-empty folder is left behind as a shell. This reaps those shells.
     *
     * Safety:
     *  - **Empty-verify before delete.** A directory is deleted only if a live
     *    `listChildren` shows no surviving child. We never trust the provider to
     *    refuse a non-empty directory (some providers cascade a folder delete
     *    over the whole subtree), so the listing is the guard. This also keeps
     *    the never-hydrated guard's intent intact: an EMPTY directory has no
     *    content to lose, so reaping it does not delete anything the user never
     *    saw.
     *  - **Scoped to this pass.** Only directories that were ancestors of a file
     *    deleted on this pass are candidates — never an arbitrary sweep of
     *    remote directories.
     *  - **Deepest-first**, so a nested empty tree collapses bottom-up.
     *  - **A kept folder stays.** A directory that still exists locally is not
     *    a candidate: the user emptied it but did not delete it.
     *  - **Best-effort.** A provider error on one directory is logged and
     *    skipped; it never fails the pass.
     *  - **Already gone is not a failure (archive#419).** A directory this pass's own
     *    DeleteRemote already removed ([alreadyDeleted]) is not a candidate, and
     *    a not-found from the listing or the delete (trashed meanwhile, e.g. by
     *    an ancestor's delete) means the goal is met — debug, not WARN.
     */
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
                // A scoped pass may delete a file at the scope root, but its
                // ancestors belong to the wider tree. Reaping one can cascade-delete
                // siblings this pass did not enumerate (archive#525).
                .filter { SyncScope.contains(it, syncPaths) }
                .filterNot { it in alreadyDeleted }
                .sortedByDescending { it.count { ch -> ch == '/' } }
        for (dir in candidates) {
            // A folder the user emptied but kept is not a shell: deleting it remotely
            // would lose its remote id, shares and metadata, and the next scan would
            // re-create it as new.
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

    // archive#419: the provider says the path does not exist (the one rule, RemoteErrors.isNotFound).
    private fun isRemoteNotFound(e: Throwable): Boolean = org.krost.unidrive.engine.RemoteErrors.isNotFound(e)

    /**
     * Ancestor directories of [filePath], immediate parent up to — but not
     * including — the sync root. `/a/b/c.txt` → `["/a/b", "/a"]`; a root-level
     * file → `[]`, so the sync root is never a reap candidate.
     */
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
            // Reserve the shared budget first: the wait for this transfer's line
            // slot runs while no permit is held (see [BandwidthPacer]).
            paced(transferBytes(action), transferSemaphore) {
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

    /**
     * The one catch ladder of a transfer, for Pass 2 and the streaming executor, download and upload, so that a fix to
     * one outcome cannot miss a copy. A success counts into [succeeded]. An auth failure is recorded in [authFailure]
     * (the first one wins) and ends the pass through [stopPass]. A cancel puts a download back to its placeholder and is
     * rethrown, never counted. A permanent refusal goes to its handler; any other failure is logged and recorded and,
     * for a download, puts the placeholder back. Every outcome but a cancel runs [settled].
     */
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
                is SyncAction.Conflict -> applyConflict(action)
                is SyncAction.CreatePlaceholder -> applyCreatePlaceholder(action)
                is SyncAction.UpdatePlaceholder -> applyUpdatePlaceholder(action)
                else -> error("not a transfer: ${action::class.simpleName}")
            }
            succeeded.incrementAndGet()
            applied()
            settled()
        } catch (e: AuthenticationException) {
            // UD-253: include exception class + full stack.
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

    // A transfer the provider refused for space: deferred to the next pass, not counted or journalled as a failure.
    // Not a failure of the item: the same transfer goes once space is freed. The first upload refused for remote space holds
    // the uploads not yet started in this pass.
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
        // A remote-space refusal's figures (path-free by the exception's contract, gkrost/unidrive-cli#1375) join the
        // reason; the line stays free of names and paths.
        val figures = (e as? InsufficientRemoteSpaceException)?.detail
        log.warn("Deferred {} to the next pass: {}{} ({})", LogPath.of(action.path), reason, figures?.let { "; $it" } ?: "", e.javaClass.simpleName)
        log.debug("Deferred {} to the next pass: {} ({})", action.path, reason, e.message)
        reporter.onWarning("Deferred: ${action.path} - $reason; retried on the next pass")
    }

    // A transfer failure that is no auth failure, no cancel and no permanent refusal of the transfer's own kind.
    private fun transferFailed(
        action: SyncAction,
        what: String,
        e: Exception,
    ) {
        val text = what.replaceFirstChar { it.uppercaseChar() } + " failed for {}: {}: {}"
        val standIn = action is SyncAction.DownloadContent && restoreToPlaceholder(action.path, action.remoteItem)
        // archive#530: one WARN line, the stack trace at DEBUG. #1161: the cloud path is named only as its LogPath hash.
        log.warn(if (standIn) "$text — left a 0-byte stand-in at the path; the next pass retries" else text, LogPath.of(action.path), e.javaClass.simpleName, e.message)
        log.debug(text, action.path, e.javaClass.simpleName, e.message, e)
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

    /**
     * gkrost/unidrive-cli#68: on a mirror, a rule file this pass's [listing] reports that this computer does not have yet
     * is downloaded now, after the listing and before the scan and the plan, so its rules apply in this pass, as a
     * mount's do. It is the download the plan would make (the row records it hydrated with the cloud's hash, so the
     * plan finds nothing left to do for it), made earlier. Fail closed as before: a rule file over the cap or of no
     * known size, one not downloaded while transfers are paused, one whose download fails or does not match the
     * cloud's hash, keeps its folder held back until the plan downloads it.
     */
    private suspend fun downloadCloudOnlyRuleFiles(
        listing: Map<String, CloudItem>,
        scope: List<String>,
    ) {
        val rules = mirrorRules ?: return
        if (!ruleFilesBeforePlan || syncDirection == SyncDirection.UPLOAD) return
        listing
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

    /** Where the cloud-only rule file [path] goes in the sync root, or null when it is not downloaded before the plan. */
    private fun ruleFileToDownload(
        path: String,
        item: CloudItem,
        maxBytes: Long,
    ): Path? {
        if (!ruleFileNotDownloaded(path) || item.size < 0L || item.size > maxBytes) return null
        val local = safeResolveLocalOrNull(syncRoot, path) ?: return null
        if (Files.exists(local, java.nio.file.LinkOption.NOFOLLOW_LINKS) && db.getEntry(path)?.isHydrated != true) return null
        if (planExcludePatterns.any { Reconciler.matchesGlob(path, it) } || guard.isReadOnlyPath(path)) return null
        // Its folder, as the rules above it decide (asking for the file itself would read the folder's own rules, the
        // file not here yet, and report it as unreadable just before it is downloaded).
        val folder = path.substringBeforeLast('/', "")
        if (folder.isNotEmpty() && ignoredByRules(folder, true)) return null
        return local
    }

    /** Downloads the rule file [path] as the plan would; false when it is not here afterwards as the cloud's copy. */
    @Suppress("TooGenericExceptionCaught") // whatever the download throws, the folder stays held back as before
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
            // Reserve the shared budget before the runner runs: the rule file's permit
            // is taken inside the runner, so the wait for its line slot holds no
            // permit (see [BandwidthPacer]). The size is capped by
            // maxRuleFileBytes (ruleFileToDownload refused larger ones).
            val transfer = transfers.runner(path)
            reservedBandwidth(item.size) { transfer { applyDownload(SyncAction.DownloadContent(path, item)) } }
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
        streamedTopLevelNames = null // an early return (fast bootstrap) must not hand finalizeStreaming the last pass's set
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
        // archive#321: when the remote walk began — the absence sweep defers the deletion verdict
        // for any row written after this instant, because these listing pages cannot have
        // seen that write.
        val gatherStartedAt = Instant.now()
        val changes = mutableMapOf<String, CloudItem>()
        // archive#401: the streaming path admits through the same collision winner-rule as
        // the buffered gather (see gatherRemoteChanges).
        val keyToPath = HashMap<String, String>()
        val collisions = HashMap<String, RemoteGather.CollisionRecord>()
        // #745 finding 6: of an id at more than one path, the gather keeps the last occurrence (GatherIdIndex); #845: the dropped one is planned, StreamingWithdrawals takes it back.
        val withdrawals = StreamingWithdrawals()
        val latestOfId = remoteGather.idIndex(changes, keyToPath, collisions, withdrawals::offer)
        // archive#403: the twin rows of state.db, for the winner rule and placeTwins.
        remoteGather.loadTwins()
        val buffer = StreamingReconcileBuffer()
        val safeAccumulator = mutableListOf<SyncAction>()
        // gkrost/unidrive-cli#449: a page can plan the same action as an earlier one (a path carried again), and a NEW
        // upload or a CreateRemoteFolder never reaches the executor claim below. Accumulate a planned action once; an
        // action that differs (a fresher remote version) is kept. Local changes no page carries are not planned by
        // pages at all (#743): finalizeStreaming plans them once, so they start in Pass 2, not during the gather.
        val accumulatedOnce = HashSet<SyncAction>()
        // A DownloadContent or an Upload can recur across pages (a path carried again) and executedPaths only fills in
        // post-completion, so claim the path here, before the send: two pages can never both forward the same
        // transfer. Lives for the gather only; Pass 2 dedups separately via executedPaths.
        val sentToExecutor =
            java.util.concurrent.ConcurrentHashMap
                .newKeySet<String>()

        // UD-223 fast-bootstrap mirror: bootstrap adopts the cursor with
        // zero enumeration, so there's nothing to stream — fall through
        // to the same map-only path as the non-streaming gather.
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
                    // See the non-streaming `gatherRemoteChanges` fast-bootstrap path
                    // for rationale. Stale `scan_in_progress_*` offsets index into a
                    // different result set than the new cursor=now delta returns.
                    db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_ID)?.let { staleScanId ->
                        log.info(
                            "UD-223 fast-bootstrap: invalidating stale scan checkpoint scan={} marker={}",
                            staleScanId,
                            db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_MARKER),
                        )
                        db.completeScan(staleScanId)
                    }
                    val stamp = Instant.now().toString()
                    val msg =
                        "UD-223 fast-bootstrap: adopted remote cursor as of $stamp. " +
                            "Items that already exist on the remote will stay invisible until they next mutate. " +
                            "Upload-direction sync is unaffected."
                    // The log line only — reporter.onWarning duplicated it on every CLI
                    // one-shot run (console appender + progress reporter, archive#532); the
                    // daemon runs with the Silent reporter either way.
                    log.warn(msg)
                    // archive#116: arm adopt-on-name-match for this run's apply pass.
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

        val useShared =
            includeShared &&
                Capability.DeltaShared in provider.capabilities()

        val onPageProgress: (Int) -> Unit = { itemsSoFar ->
            reporter.onScanProgress("remote", itemsSoFar)
        }

        var allComplete = true
        // Items the provider listed but could not place below a permanently gone folder
        // (DeltaPage.unreachableIds): the absence sweep treats them as present.
        val unreachable = org.krost.unidrive.engine.GatheredUnreachable()
        // The entries the provider could not read (DeltaPage.skippedPaths): persisted with the
        // completeness flag so the status can name the blocked folder (archive#1234).
        val skippedPaths = LinkedHashSet<String>()
        val activeScan = db.getActiveScan(staleThreshold = java.time.Duration.ofHours(SCAN_CHECKPOINT_STALE_HOURS))
        val scanId =
            activeScan?.scanId
                ?: db.beginScan(initialMarker = null)
        val resumedItems: Iterable<CloudItem> =
            if (activeScan != null) db.stagedRowsSnapshot(scanId) else emptyList()
        if (activeScan != null) {
            log.info("Resuming streaming-reconciliation scan id={} marker={}", scanId, activeScan.marker)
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
            val page =
                if (useShared) {
                    when (val r = provider.deltaWithShared(c)) {
                        is CapabilityResult.Success -> r.value
                        is CapabilityResult.Unsupported -> provider.delta(c, onPageProgress, scanContext)
                    }
                } else {
                    provider.delta(c, onPageProgress, scanContext)
                }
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

        // archive#115 streaming fix (page-order-independent): obtain the complete set of
        // remote top-level folder names with ONE cheap listing of the root's direct
        // children BEFORE the streaming loop starts.  XDG aliasing only concerns
        // top-level folders, so this single call is sufficient and does not defeat
        // streaming (we are NOT fetching the full tree — just root/children).
        //
        // This replaces the previous 1-page-lookahead accumulator
        // (accumulatedTopLevelNames), which failed when the canonical folder
        // (e.g. /Pictures) arrived more than one page after the slice carrying the
        // aliasable children (e.g. /Bilder/...) — remote delta/enumeration order
        // is NOT guaranteed to be parent-first.  With a stable pre-fetched set,
        // every resolveSlice() call receives the same complete set regardless of
        // which page the canonical folder's delta entry falls on.
        val stableRemoteTopLevelNames: Set<String> =
            try {
                provider
                    .listChildren("/")
                    .filter { it.isFolder && !it.deleted }
                    .mapTo(mutableSetOf()) { it.name }
            } catch (e: CancellationException) {
                // A stop is not a failed listing: the pass ends here, it does not go on without the set (#439).
                throw e
            } catch (e: Exception) {
                // Non-fatal: if the preliminary listing fails (e.g. network glitch,
                // provider doesn't support it), fall back to an empty set so
                // resolveSlice() derives alias context from each page's own items
                // (pre-fix behaviour — still better than crashing the sync).
                log.warn(
                    "#115: preliminary root-children listing failed ({}); " +
                        "XDG aliasing may not fire for streaming pages whose canonical " +
                        "folder entry falls on a later page.",
                    e.message,
                )
                emptySet()
            }
        streamedTopLevelNames = stableRemoteTopLevelNames

        // Per-page reconciliation with 1-page rename-coalescing lookahead
        // (spec §3) on a bounded backpressure channel (spec §4).
        //
        // Producer coroutine: drives nextPage() in a loop, runs the
        // lookahead merge, and sends ready-to-reconcile page slices into
        // the channel. When the consumer falls behind, the send() suspends
        // — which suspends nextPage() — which back-pressures the
        // provider's delta() and its internal speculativeFetchPages
        // through coroutineScope semantics.
        //
        // Consumer coroutine: receives page slices, runs resolveSlice
        // against the full local map, classifies through
        // StreamingReconcileBuffer, accumulates safe-now actions, and
        // flips the staged-row state-machine on scan_staging.
        //
        // Channel capacity (STREAMING_RECONCILE_CHANNEL_CAPACITY = 4)
        // matches the per-provider transfer concurrency floor per spec
        // §4 decision 2. Backpressure pauses the scan instead of buffering
        // unboundedly: peak memory is bounded by 4 × page-size irrespective
        // of total drive size.
        data class HeldItem(val resolved: CloudItem, val originalId: String)
        data class PageSlice(
            val slice: Map<String, CloudItem>,
            val ids: List<String>,
            // The complete set of remote top-level folder names, pre-fetched
            // before the streaming loop (page-order-independent).  Passed to
            // resolveSlice() so XDG-alias context is built from the FULL stable
            // set regardless of which delta page the canonical folder entry
            // (e.g. /Pictures) falls on.
            val stableRemoteTopLevelNames: Set<String>,
            val withdrawn: List<CloudItem>,
        )

        val pageChannel =
            kotlinx.coroutines.channels
                .Channel<PageSlice>(capacity = STREAMING_RECONCILE_CHANNEL_CAPACITY)

        // Per-page streaming dispatch: as each page reconciles, its safe-now
        // DownloadContent and Upload actions are forwarded to an executor
        // coroutine that dispatches them concurrently with the still-running
        // gather. Time-to-first-byte goes from "full enum then transfers"
        // to "first transfer fires ~30 s after start, the rest stream in
        // as pages reconcile." The executor uses the same applyDownload /
        // applyUpload paths as Pass 2 and bumps the shared counters, so
        // the final onSyncComplete totals reflect the streamed transfers.
        // Pass 2 checks `executedPaths` to skip re-dispatch on the same
        // path. Capacity matches the page-channel: bounded memory under
        // backpressure.
        val executorChannel =
            kotlinx.coroutines.channels
                .Channel<SyncAction>(capacity = STREAMING_RECONCILE_CHANNEL_CAPACITY)
        // Pages held until the listing is published and the local scan has run. Empty when the scan
        // already happened before this gather (no mirror rules): pages are sent as they are flushed.
        val deferredSlices = mutableListOf<PageSlice>()

        try {
            coroutineScope {
                // Reference to this outer scope. The executor launches dispatch
                // jobs into it (rather than into a child scope) so an auth-
                // failure cancel here propagates to consumer + producer too,
                // mirroring Pass 2's `this@coroutineScope.cancel()` shape.
                val gatherScope = this

                // Consumer: reconcile slices as they arrive. Forward safe-now
                // transfer actions to the executor; the rest land in
                // safeAccumulator for the engine's final Pass 1 / Pass 2 sweep.
                val consumerJob =
                    launch {
                        for (pageSlice in pageChannel) {
                            withdrawals.apply(pageSlice.withdrawn, pageSlice.slice, safeAccumulator, accumulatedOnce, sentToExecutor, buffer) { reconciler.remoteToLocal(it, pageSlice.stableRemoteTopLevelNames) }
                            if (pageSlice.slice.isEmpty()) continue
                            val pageLocal = resolvedLocal.get()
                            val pageActions =
                                reconciler.resolveSlice(
                                    pageSlice.slice,
                                    pageLocal,
                                    scope,
                                    pageSlice.stableRemoteTopLevelNames,
                                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                                    landedRemoteId = buffer::landedIdAt,
                                )
                            val safeNow = buffer.classify(pageActions)
                            safeNow.filterTo(safeAccumulator) { accumulatedOnce.add(it) }
                            for (action in streamableNow(safeNow)) {
                                if (action is SyncAction.DownloadContent || action is SyncAction.Upload) {
                                    // archive#200(b): a NEW-local upload must NOT dispatch mid-gather —
                                    // enumeration completeness isn't known until scan-end. It stays in
                                    // safeAccumulator, so finalizeStreaming's gate either keeps it
                                    // (complete → uploaded in Pass 2) or defers it (incomplete),
                                    // never duplicating an un-enumerated remote file. Downloads and
                                    // MODIFIED/replace uploads still stream concurrently.
                                    if (action is SyncAction.Upload && pageLocal[action.path] == ChangeState.NEW) continue
                                    // Claim before forwarding so a transfer re-emitted on a later
                                    // page is sent to the executor exactly once. add() returns
                                    // false when already claimed; concurrent set so two page-slices
                                    // can't both win the claim.
                                    //
                                    // An Upload's local content is fixed for the gather
                                    // (localChanges is computed once), so a MODIFIED upload that
                                    // recurs across pages is a true duplicate — claim by path.
                                    // A DownloadContent, however, carries this page's remote
                                    // metadata: if the remote was edited again on a later page the
                                    // later DownloadContent is a genuinely-newer transfer, so key
                                    // it on (path, hash, modified) — only an identical re-emission
                                    // is dropped, never a fresher remote version.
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
                        // Producer is done and we drained the page channel; the
                        // executor can stop accepting new work and finish its
                        // in-flight items.
                        executorChannel.close()
                    }

                // Executor: dispatch safe-now transfers concurrently with the
                // gather. Mirrors the Pass 2 dispatch shape (foreground priority,
                // shared semaphore, restore-to-placeholder on download failure)
                // so a streamed transfer is indistinguishable from a Pass 2
                // dispatch in terms of side effects. Launches into `gatherScope`
                // (not into a child scope) so an auth failure cancels consumer
                // + producer too, matching Pass 2's behaviour.
                // perProviderConcurrency workers take the queued transfers, instead of a coroutine per transfer
                // parked on the transfer budget. The queue is unbounded on purpose: a full queue would hold back
                // executorChannel and with it the enumeration, which a slow transfer must not stall. It holds
                // the small items, not coroutines.
                val workers = BoundedLauncher(gatherScope, perProviderConcurrency, kotlinx.coroutines.channels.Channel.UNLIMITED)
                val executorJob =
                    launch {
                        // Serialize transfers that target the SAME path, in channel (page)
                        // order. A path can surface a second transfer on a later page — a
                        // remote edited again mid-enumeration yields a newer DownloadContent
                        // with different metadata, which the content-aware claim deliberately
                        // lets through. If both ran concurrently to the same destination + DB
                        // row, a slower earlier-page transfer could finish last and overwrite
                        // the fresher bytes/metadata. Chaining each path's job onto the prior
                        // one (join, which waits without rethrowing) makes the later page win.
                        // Distinct paths get a null prior, so they still run concurrently. The
                        // loop is single-threaded, so this map needs no synchronisation.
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
                            // gkrost/unidrive-cli#582: a cloud name with a lone surrogate is refused here, at the page's
                            // admission, before the slice reconciles and dispatches: no action is planned for it, no row
                            // is written, and the warning is the once-per-name one the final filter shares. The id stays
                            // in the page's ids above (checkpoint accounting) and in the absence sweep's unreachable set, as an
                            // item the provider listed but this pass does not take: a row tracked under the same id (the cloud
                            // renamed it to this name) is not a remote deletion, and the folders above it stay (as for any
                            // unreachable item). The cloud copy is left alone.
                            val surrogateIssue = loneSurrogatePathIssue(item.resolved.path)
                            if (surrogateIssue != null) {
                                unreachable.ids.add(item.originalId)
                                if (loneSurrogateWarned.add(item.resolved.path)) LogPath.warn(log, "Skipping cloud item {}: {}", LogPath.hashed(item.resolved.path), LogPath.atDebug(surrogateIssue))
                                continue
                            }
                            // archive#401: single admit into the gather map. The page slice carries the key's winner only when
                            // THIS page's item is it (a twin that lost to an earlier page's winner was already reconciled).
                            val winner = latestOfId.admitLatest(item.resolved)
                            if (winner.id == item.resolved.id) {
                                slice[winner.path] = winner
                            }
                        }
                        reporter.onScanProgress("remote", changes.size)
                        // Pass the pre-fetched complete top-level set (page-order-independent).
                        val page = PageSlice(slice, ids, stableRemoteTopLevelNames, withdrawals.take())
                        if (deferUntilListing) deferredSlices.add(page) else pageChannel.send(page)
                    }

                    suspend fun ingestPage(page: DeltaPage) {
                        persistPendingCursor(page.cursor)

                        // Resolve and stage the new page's items, keyed by remote id or, when the item carries none, by path (a Dropbox
                        // tombstone has an empty id; keyed "" the tombstones of one page would overwrite each other). A null
                        // resolve leaves the lookahead; a tombstone with no row still ends its id's live occurrence: admitted, held, or earlier on this page.
                        val newItems = LinkedHashMap<String, HeldItem>()
                        for (item in page.items) {
                            val resolved = resolveItemPath(item) ?: run { latestOfId.unplacedTombstone(item, heldItems, newItems); continue }
                            newItems[resolved.id.ifEmpty { resolved.path }] = HeldItem(resolved, resolved.id)
                        }

                        // Merge step: an id in newItems that also lives in the held page gets
                        // its held entry's path overridden with the new page's path (later page
                        // wins). A path-keyed entry (empty id) never merges: renames carry an id.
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

        if (allComplete) {
            db.completeScan(scanId)
        }

        // archive#403: the twins get their decorated keys once every page is in (RemoteGather.placeTwins). A page may have
        // planned a twin at the name a later page's item won: that plan is dropped while it is still unapplied, and
        // every re-keyed item is planned here at its own key, with the resolution the pages get.
        val keyedBefore = HashMap(changes)
        remoteGather.placeTwins(changes, collisions, isFullSync)
        // A re-keyed tombstone too: scan-end counts its new key as carried, so only this meets a local change there.
        val rekeyed = changes.filter { (key, item) -> keyedBefore[key]?.id != item.id }
        if (rekeyed.isNotEmpty()) {
            safeAccumulator.removeAll { action ->
                val planned =
                    when (action) {
                        is SyncAction.DownloadContent -> action.remoteItem
                        is SyncAction.CreatePlaceholder -> action.remoteItem
                        is SyncAction.UpdatePlaceholder -> action.remoteItem
                        else -> null
                    }
                planned != null && changes[action.path].let { it != null && it.id != planned.id }
            }
            val rekeyedActions =
                reconciler.resolveSlice(
                    rekeyed,
                    resolvedLocal.get().filterKeys { it in rekeyed },
                    scope,
                    stableRemoteTopLevelNames,
                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                )
            safeAccumulator.addAll(buffer.classify(rekeyedActions))
        }

        // archive#401: report suppressed twins BEFORE the absence sweep so their ids are
        // excluded from reaping (same ordering as the buffered gather).
        val collisionLoserIds = reportGatheredCollisions(collisions, dryRun = false)

        if (isFullSync && allComplete) {
            val listedKeys = HashSet(changes.keys)
            detectMissingAfterFullSync(changes, collisionLoserIds, remoteGather.listingStartedAt(gatherStartedAt, activeScan), unreachable.held)
            // The absence sweep adds tombstones for rows no listing page carried, so no page slice reconciled them.
            // Plan them here with the same resolution the pages get (a deferred DeleteLocal, an edited or hydrated
            // file kept), or a streamed pass would never apply a remote deletion that only a full listing shows.
            val sweepTombstones = changes.filterKeys { it !in listedKeys }
            if (sweepTombstones.isNotEmpty()) {
                val sweepLocalPaths =
                    sweepTombstones.values.mapNotNullTo(HashSet()) { db.getEntryByRemoteId(it.id)?.path }
                val sweepActions =
                    reconciler.resolveSlice(
                        sweepTombstones,
                        resolvedLocal.get().filterKeys { it in sweepLocalPaths },
                        scope,
                        stableRemoteTopLevelNames,
                        downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                    )
                safeAccumulator.addAll(buffer.classify(sweepActions))
            }
        } else if (isFullSync) {
            val msg =
                "UD-360: at least one delta page returned complete=false; " +
                    "skipping detectMissingAfterFullSync to avoid spurious del-local actions. " +
                    "The missing inventory will be picked up on the next sync run."
            log.warn(msg)
            reporter.onWarning(msg)
        }
        remoteGather.recordUnreachable(unreachable, isFullSync)
        // Record the gather's full-enumeration verdict (see gatherRemoteChanges).
        cursorState.setLastGatherFull(isFullSync)
        if (!allComplete) {
            db.setSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY, "true")
        }

        val deferred = buffer.drainDeferred()
        Triple(changes, safeAccumulator + deferred, resolvedLocal.get())
    }

    // Internal for the placeholder-overwrite guard test (#768).
    internal suspend fun applyCreatePlaceholder(
        action: SyncAction.CreatePlaceholder,
        // A conflict the cloud won: what is on disk is not the remote's content, whatever its size.
        localBytesLost: Boolean = false,
        // #768: the (mtime, size) of the local bytes a last-writer-wins caller judged and backed up to the conflict log.
        // Only an edit made after that judgement is kept aside; null judges against the row's last-synced state.
        lostBytesBackedUp: Pair<Long, Long>? = null,
    ) {
        // archive#230 (PR archive#242 review): applyDownload guards the file-download path, but folders and
        // "both new" adopt placeholders reach createFolder/createPlaceholder here. A name that
        // cannot exist on the local filesystem (Windows reserved / all-dots / trailing-dot, etc.)
        // would fail the mkdir every poll cycle. Quarantine the row instead — the same flag
        // handlePermanentDownloadFailure sets, so the reconciler's recovery loop skips it
        // thereafter (Reconciler.kt) — rather than re-attempting an impossible create forever.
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
        // UD-222: under the new routing (Reconciler), CreatePlaceholder is only emitted for
        //   - folders (mkdir)
        //   - "both new" adopt (local file already matches remote size)
        //   - conflict-resolution internal invocations that want a downloaded file
        // Non-folder remote-new/remote-modified goes through DownloadContent in Pass 2. The
        // `shouldHydrate` field is vestigial — download now triggers whenever the local side
        // lacks real content, so that sparse leftovers from an interrupted sync get re-hydrated
        // instead of silently adopted as NUL bytes.
        val item = action.remoteItem
        val localPath = placeholder.resolveLocal(action.path)
        val sizeMatch = !item.isFolder && Files.isRegularFile(localPath) && Files.size(localPath) == item.size
        val hasRealContent = sizeMatch && !localBytesLost && !placeholder.isSparse(localPath, item.size)
        val shouldDownload = !item.isFolder && item.size > 0 && !hasRealContent
        var downloadReceipt: DownloadReceipt? = null
        var downloadedHash: String? = null
        // #768: a download, or the empty placeholder of a 0-byte remote, replaces what is at the path. A local file that
        // differs from the state its row last synced (an edit since the scan, or a file no baseline vouches for) is kept
        // aside as a conflict-local copy. The empty placeholder keeps it now; a download keeps it at the placement, once
        // the cloud's bytes are in (a failed download leaves the file where it is, archive#1045), and also keeps an
        // edit that lands during the transfer, as applyDownload does. A last-writer-wins loser the conflict log backed
        // up is judged against the stats it was backed up with, so only a later edit is kept.
        val replacesLocal = !item.isFolder && (shouldDownload || !sizeMatch)
        val keepNow = replacesLocal && lostBytesBackedUp == null && differsFromSyncedState(action.path, localPath, item)
        if (keepNow && !shouldDownload) {
            keepAppearedFileAside(action.path, localPath, "was not in its synced state when its empty cloud file was placed")
        }
        // What the download keeps aside at its placement.
        var keptLocalEdit: String? = null
        val placementGuard = if (shouldDownload) placementGuard(action.path, localPath, keepNow, lostBytesBackedUp) else null
        val before = if (shouldDownload) db.getEntry(action.path) else null // #1018 item 16: its upload digest

        withEchoSuppression(action.path) {
            if (item.isFolder) {
                placeholder.createFolder(action.path, item.modified)
            } else if (shouldDownload) {
                // archive#1045: no stub first. The download places the file when its bytes are complete; a stub it leaves
                // behind by failing reads as an edit of the file, and the next pass would upload it over the
                // cloud's content. (Whatever is at the path now stays until then.)
                placeholder.prepareParent(action.path)
            } else if (!sizeMatch) {
                placeholder.createPlaceholder(action.path, item.size, item.modified)
            }

            if (shouldDownload) {
                try {
                    // UD-225b: prefer id-based dispatch — path-based download triggers
                    // a per-segment folder traversal in resolveFolder which can fail
                    // on transient 503s or sanitization edge cases (UD-317).
                    // archive#115: the REMOTE source is item.path (canonical); the local
                    // destination is localPath (resolved from the real-local action.path).
                    // archive#491: in the provider's own spelling, which a name that is not NFC keeps at the provider.
                    val (receipt, keptAtPlacement) =
                        downloadByIdOrPathWithHash(item, remoteGather.cloudPathOf(item), localPath, item.modified?.toEpochMilli(), placementGuard, before?.uploadDigest)
                    downloadReceipt = receipt; db.recordHydrationPlacement(action.path, PLACED_BY_SYNC) // gkrost/universal-drive-core#1250: the download placed the content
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
        // archive#396: only bytes the engine just wrote get a local hash; an adopted file is not re-read.
        db.upsertEntry(
            if (shouldDownload) {
                withDownloadedHash(entry, checkNotNull(downloadReceipt), downloadedHash, before)
            } else {
                entry
            },
        )
        if (item.isFolder) db.clearPendingLocal(action.path)
        // The kept edit of a download goes up in this pass, as applyDownload's does; the next scan uploads any other.
        keptLocalEdit?.takeIf { syncDirection != SyncDirection.DOWNLOAD }?.let { uploadKeptLocalEdit(it, item.path.substringBeforeLast('/')) }
    }

    private suspend fun applyUpdatePlaceholder(action: SyncAction.UpdatePlaceholder) {
        val item = action.remoteItem
        // #768: the re-download replaces the local bytes; an edit since the last sync, or a file no baseline vouches for,
        // is kept aside first (the next scan uploads it).
        if (action.wasHydrated && !item.isFolder) {
            val localPath = placeholder.resolveLocal(action.path)
            keepLocalEditAsideIfEditedSinceScan(action.path, localPath) ?: keepUnbaselinedFileAside(action.path, localPath, item)
        }
        if (versionManager != null && action.wasHydrated && !item.isFolder) snapshotVersion(action.path, placeholder.resolveLocal(action.path))
        var downloadReceipt: DownloadReceipt? = null
        var downloadedHash: String? = null
        val before = db.getEntry(action.path) // #1018 item 16: its upload digest
        withEchoSuppression(action.path) {
            if (action.wasHydrated && !item.isFolder) {
                try {
                    // UD-225b: id-based dispatch (see applyCreatePlaceholder).
                    // archive#115: remote source = item.path (canonical); dest = real-local.
                    val localPath = placeholder.resolveLocal(action.path)
                    val receipt = downloadByIdOrPathWithHash(item, remoteGather.cloudPathOf(item), localPath, item.modified?.toEpochMilli(), uploadDigest = before?.uploadDigest).first
                    downloadReceipt = receipt; db.recordHydrationPlacement(action.path, PLACED_BY_SYNC) // gkrost/universal-drive-core#1250: the download placed the content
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
        // archive#396: the hydrated branch above re-downloaded real bytes; metadata-only updates did not.
        db.upsertEntry(
            if (action.wasHydrated && !item.isFolder) {
                withDownloadedHash(entry, checkNotNull(downloadReceipt), downloadedHash, before)
            } else {
                entry
            },
        )
    }

    // #264: a metadata-only remote change on a file whose bytes the row already records. The
    // local mtime follows the remote's (what the download would have set), the row records the
    // delivered metadata, and no transfer runs. The pin, hydration and quarantine marks stay:
    // the touch learns nothing new about a quarantined identifier — its own delivery ends that.
    // Internal for the metadata-touch placement test (as applyDownload for the download-placement test).
    internal fun applyTouchMetadata(action: SyncAction.TouchMetadata) {
        val item = action.remoteItem
        val row = db.getEntry(action.path) ?: return
        val localPath = placeholder.resolveLocal(action.path)
        // gkrost/unidrive-cli#451: an edit that landed between the scan and this touch must not be touched
        // over — a same-size rewrite (a database, a vault file) would vanish: the mtime reset below plus the
        // baseline this touch records would read as synced at the next scan, and a later cloud change would
        // download over the edit. The touch is skipped whole: the row keeps its baseline, the next pass
        // re-derives both the touch and the edit. A file that moved away has nothing to touch either.
        if (!Files.isRegularFile(localPath) || editedSinceScan(localPath, row)) return
        placeholder.restoreMtime(action.path, item.modified)
        db.upsertEntry(
            row.copy(
                remoteId = item.id,
                remoteHash = item.hash,
                remoteVersion = item.version,
                remoteContentId = item.contentId ?: row.remoteContentId,
                // gkrost/unidrive-cli#414: the delivered item's stored object moves with the version the row takes;
                // an item that names none keeps the row's (a metadata-only touch need not carry one).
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
        uploadDigest: UploadDigest? = null, // gkrost/unidrive-cli#1018 item 16: the replaced row's (Transfers.uploadDigestRefusal)
    ): Pair<DownloadReceipt, String?> {
        // Check the provider's result before it can replace the last good local copy. A broken provider may
        // return normally after writing short bytes; its own staging contract is not the mirror's safety net.
        Files.createDirectories(destination.parent)
        val staging = destination.resolveSibling(stagingSiblingName(destination.fileName.toString(), ".mirror${org.krost.unidrive.FrozenNames.STAGING_SUFFIX}"))
        try {
            val receipt = Transfers.downloadByIdOrPathWithHash(provider, item, remotePath, staging, targetMtimeMillis, fileTally, downloadEventRetries)
            requireCompleteDownload(remotePath, item, receipt)
            // The version this machine uploaded must bring the bytes it sent; a refusal moves nothing (the finally drops the staging).
            Transfers.uploadDigestRefusal(remotePath, uploadDigest, Transfers.readVersionKey(item, receipt), receipt, provider.hashAlgorithm())?.let { throw it }
            // gkrost/unidrive-cli#451: the transfer ran; the file may no longer be what the check cleared. A
            // save that landed mid-transfer moves aside as a conflict-local copy before the replace, the way
            // the pre-transfer check one scope earlier kept the edits that landed before it. Stats null (the
            // path was empty when cleared) judges against the row instead.
            val keptMidTransfer =
                guard?.let { checked ->
                    if (checked.absent) {
                        // The path was PROVEN empty when cleared: a regular file that is here now appeared
                        // during the transfer. It has no row baseline to judge it against (an unhydrated
                        // row's own stats are null, which the edited-since check would read as unedited),
                        // so it is kept aside unconditionally, before the replace can take its bytes.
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
            // #562 review: a download that fails or is cancelled after bytes crossed the line has no receipt, and
            // its reservation would refund the whole forecast — repeated partial failures could then bypass the cap.
            // The staged file's size at cleanup is the engine's observation of what crossed; the success path never
            // reports here (the staging is moved by then), so nothing is charged twice.
            reportStagedBytesCrossed(staging)
            Files.deleteIfExists(staging)
        }
    }

    // #562 review: what a failed or cancelled download had already written to its staging file, told to the
    // transfer's meter so the reservation keeps that much of its forecast. Outside a paced transfer there is no
    // meter to tell; a provider that cleans up after itself leaves nothing observable, which refunds as before.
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

    // Internal for the download-placement test (as applyConflict for the refused-case-collision test).
    internal suspend fun applyDownload(action: SyncAction.DownloadContent) {
        log.debug("Download: {} ({} bytes)", action.path, action.remoteItem.size)
        // archive#230: a name that cannot exist on the local filesystem (Windows
        // all-dots / trailing-dot / reserved device name, etc.) can never be
        // downloaded here. Surface it as a permanent failure so the row is
        // quarantined (handlePermanentDownloadFailure) instead of re-attempted
        // every poll cycle.
        localNameIssue(action.path)?.let { issue ->
            throw UnsupportedRemoteObjectDownloadException(
                "cannot represent '${action.path}' on the local filesystem: $issue",
                reason = "its name cannot exist in the local file system",
            )
        }
        // The strict-name quarantine returns, it does not throw: handlePermanentDownloadFailure would restore a
        // placeholder — materialising the very name the mode refuses to materialise.
        if (quarantineForCloudName(action.path, action.remoteItem.id)) return
        val localPath = placeholder.resolveLocal(action.path)
        // A download replaces the local bytes only when the file still has the stats the row recorded at scan
        // time. An edit that lands between the scan and this placement (pass 2 queued, a long streaming gather)
        // has another mtime or size, and the provider places the download over it with nothing logged. The edit
        // is moved aside as a conflict-local copy first, the way applyKeepBoth keeps a losing local edit.
        val keptLocalEdit =
            keepLocalEditAsideIfEditedSinceScan(action.path, localPath) ?: keepUnbaselinedFileAside(action.path, localPath, action.remoteItem)
        // gkrost/unidrive-cli#451: the check above covers scan→now; the transfer it clears can run minutes.
        // Its stats travel with the download and are re-checked at the placement, so a save landing
        // mid-transfer is kept as a conflict-local copy too, the way the tracking engine's download
        // re-checks after its transfer. Null stats: the path was empty here (nothing, or the edit above
        // already moved aside) and the placement judges off the row instead — unless the path is also
        // PROVEN absent, in which case a file appearing mid-transfer is kept aside on its own (#513 review).
        val preTransferStats = statBeforeUpload(localPath)
        val preTransferGuard =
            PreTransferGuard(
                action.path,
                preTransferStats,
                absent = preTransferStats == null && !Files.exists(localPath, java.nio.file.LinkOption.NOFOLLOW_LINKS),
            )
        snapshotVersion(action.path, localPath)
        // UD-113: capture pre-action hash for the audit oldHash field. #1018 item 16: and the row's upload digest.
        val before = db.getEntry(action.path)
        val prevHash = before?.remoteHash
        try {
            var downloadReceipt: DownloadReceipt? = null
            var downloadedHash: String? = null
            var keptMidTransfer: String? = null
            withEchoSuppression(action.path) {
                // UD-225b: id-based dispatch — see applyCreatePlaceholder for rationale.
                // archive#115: remote source = remoteItem.path (canonical); local
                // destination = localPath (resolved from real-local action.path).
                val (receipt, midTransferEdit) = downloadByIdOrPathWithHash(
                    action.remoteItem,
                    remoteGather.cloudPathOf(action.remoteItem),
                    localPath,
                    action.remoteItem.modified?.toEpochMilli(),
                    guard = preTransferGuard,
                    uploadDigest = before?.uploadDigest,
                )
                downloadReceipt = receipt; db.recordHydrationPlacement(action.path, PLACED_BY_SYNC) // gkrost/universal-drive-core#1250: the download placed the content
                // A provider that reports no bytes while it downloads is charged once, for what it wrote.
                currentTransferMeter()?.movedTotal(receipt.bytesWritten)
                downloadedHash = stagedLocalHash(localPath, receipt)
                keptMidTransfer = midTransferEdit
                if (!receipt.mtimeAppliedBeforePlacement) placeholder.restoreMtime(action.path, action.remoteItem.modified)
            }

            if (verifyIntegrity) {
                // #567: a read of the whole file, so off the event loop (the other transfers run on it).
                val verified =
                    offLoop { HashVerifier.verify(localPath, action.remoteItem.hash, algorithm = provider.hashAlgorithm()) }
                if (!verified) {
                    reporter.onWarning("Integrity check failed: ${action.path}")
                }
            }

            val entry = entryFromCloudItem(action.remoteItem, action.path, isHydrated = true)
            // #567: the row is committed off the event loop, with the commits of the transfers beside it; this call
            // returns only once it is durable, as the plain upsert did.
            transferRows.upsertEntry(withDownloadedHash(entry, checkNotNull(downloadReceipt), downloadedHash, before))
            // The bytes of a renamed item are at the row's path: the failed local move this mark remembers is made up.
            if (db.pendingLocalMarkAt(action.path)?.let { PendingLocal.moveFrom(it) } != null) db.clearPendingLocal(action.path)
            auditLog?.emit(
                action = "Download",
                path = action.path,
                size = action.remoteItem.size,
                oldHash = prevHash,
                newHash = action.remoteItem.hash,
                result = "success",
            )
            // The kept edit goes up in this pass, not on the next one (the plan was made before the copy existed).
            // gkrost/unidrive-cli#451: the copy the placement kept aside mid-transfer goes up the same way.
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

    // Uploads the conflict-local copy [keptLocalEdit] that applyDownload or applyDeleteLocal moved aside,
    // best effort, as applyKeepBoth uploads its copy: a failed upload leaves the copy local-only, and the
    // next scan uploads it. A cancellation and an authentication failure are not swallowed: they fail the
    // action that kept the copy.
    private suspend fun uploadKeptLocalEdit(
        keptLocalEdit: String,
        // The canonical remote directory the canonical file lived in (`remotePath ?: path` up to the last '/').
        canonicalRemoteParent: String,
    ) {
        // archive#115: the copy belongs next to the canonical remote file, as the reconciler's own Upload would.
        val canonicalCopy = canonicalRemoteParent + "/" + keptLocalEdit.substringAfterLast('/')
        val copyTarget = if (canonicalCopy != keptLocalEdit) canonicalCopy else null
        try {
            applyUpload(SyncAction.Upload(keptLocalEdit, remoteTarget = copyTarget), resolveRefusal = false)
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: AuthenticationException) {
            throw e
        } catch (e: Exception) {
            log.warn("Conflict copy {} was kept locally but not uploaded yet: {}", keptLocalEdit, e.message)
        }
    }

    // Whether the file at [localPath] sits off the stats its row recorded at scan time: an edit landed
    // between the scan and the action about to touch the file. A placeholder artifact (a 0-byte stub,
    // a freed placeholder whose zeros a tool's mtime touch survived, a partial download) is not an edit.
    private fun editedSinceScan(
        localPath: Path,
        row: SyncEntry,
        // A caller that already judged these bytes (last-writer-wins) passes the stats it saw.
        // Null uses the row, which is the scan baseline.
        baselineMtime: Long? = null,
        baselineSize: Long? = null,
    ): Boolean {
        if (looksLikePlaceholder(localPath, row, shorterIsPartialDownload = false)) return false
        val mtime = baselineMtime ?: row.localMtime ?: return false
        val size = baselineSize ?: row.localSize ?: return false
        val stat = Transfers.statBeforeUpload(localPath) ?: return false
        return stat.first != mtime || stat.second != size
    }

    // Moves [localPath] aside as a conflict-local copy when its current stats differ from the row's baseline
    // (localMtime, localSize): an edit landed between the scan and the action about to replace or remove the
    // file. Returns the copy's path, or null when there is nothing to keep — the file is absent, untracked, or
    // still at the baseline the scan recorded.
    private suspend fun keepLocalEditAsideIfEditedSinceScan(
        path: String,
        localPath: Path,
        // What the plan that is about to clobber the file was made for, for the warning text.
        plannedFor: String = "download",
        // The remote side the baseline lost to, for the conflict record.
        remoteState: ChangeState = ChangeState.MODIFIED,
        baselineMtime: Long? = null,
        baselineSize: Long? = null,
    ): String? {
        if (!Files.isRegularFile(localPath)) return null
        val row = db.getEntry(path) ?: return null
        if (!editedSinceScan(localPath, row, baselineMtime, baselineSize)) return null
        return keepAppearedFileAside(path, localPath, "was edited after the scan planned its $plannedFor", remoteState)
    }

    // #768: whether the local file at [path] differs from the state its row last synced: edited since the scan, or a
    // file no row baseline vouches for (isLocalFileWithoutBaseline). Moves nothing.
    private suspend fun differsFromSyncedState(
        path: String,
        localPath: Path,
        remote: CloudItem,
    ): Boolean {
        if (!Files.isRegularFile(localPath)) return false
        val row = db.getEntry(path)
        if (row != null && editedSinceScan(localPath, row)) return true
        return isLocalFileWithoutBaseline(row, localPath, remote) {
            offLoop { HashVerifier.compare(localPath, remote.hash, provider.hashAlgorithm()) }
        }
    }

    // #742: a file at a download's destination no row baseline vouches for is kept aside (isLocalFileWithoutBaseline).
    private suspend fun keepUnbaselinedFileAside(
        path: String,
        localPath: Path,
        remote: CloudItem,
    ): String? =
        if (isLocalFileWithoutBaseline(db.getEntry(path), localPath, remote) {
                offLoop { HashVerifier.compare(localPath, remote.hash, provider.hashAlgorithm()) }
            }
        ) {
            keepAppearedFileAside(path, localPath, "already existed locally when its download started")
        } else {
            null
        }

    // Moves a regular file that is at a download's destination without a row baseline aside as a conflict-local
    // copy (#513 review: one that APPEARED during the transfer after the destination was proven empty; #742: one
    // there when the download started), before the placement replaces it. [circumstance] completes the warning
    // "Conflict: <path> ...". Returns the copy's path, or null when nothing is there.
    private suspend fun keepAppearedFileAside(
        path: String,
        localPath: Path,
        circumstance: String = "appeared during the download that was cleared for its empty destination",
        remoteState: ChangeState = ChangeState.MODIFIED,
    ): String? {
        if (!Files.isRegularFile(localPath)) return null
        val conflictPath =
            keepBothCopyPath(path, conflictStamp()) { candidate ->
                Files.exists(placeholder.resolveLocal(candidate), java.nio.file.LinkOption.NOFOLLOW_LINKS) || db.getEntry(candidate) != null
            }
        withEchoSuppression(conflictPath) {
            Files.move(localPath, placeholder.resolveLocal(conflictPath))
        }
        reporter.onWarning("Conflict: $path $circumstance; the file is kept as $conflictPath")
        conflictLog?.record(
            path = path,
            localState = ChangeState.MODIFIED.name,
            remoteState = remoteState.name,
            policy = "KEEP_BOTH",
            loserFile = null,
        )
        return conflictPath
    }

    private suspend fun applyUpload(
        action: SyncAction.Upload,
        // gkrost/unidrive-cli#57: the cloud version this write replaces when it is not the row's: the one a last-writer-wins
        // conflict decided to overwrite. Null: the row's.
        replaces: CloudItem? = null,
        // A refused write is resolved once (compared, adopted or kept both); the writes of that resolution are not resolved again.
        resolveRefusal: Boolean = true,
    ) {
        // archive#115: LOCAL read uses action.path (the real local path); the REMOTE
        // upload target is action.remoteTarget ?: action.path. For a non-aliased
        // upload remoteTarget is null, so remotePath == action.path and this is
        // byte-identical to pre-archive#115 behaviour.
        val localPath = placeholder.resolveLocal(action.path)
        val remotePath = action.remoteTarget ?: action.path
        val sizeForLog = if (Files.isRegularFile(localPath)) Files.size(localPath) else -1L
        // UD-753: per-operation log at the engine (was repeated across provider services).
        log.debug("Upload: {} -> {} ({} bytes)", action.path, remotePath, sizeForLog)
        // UD-113: capture pre-action remote hash so the audit entry's oldHash reflects
        // the version we replaced (or null for a fresh upload).
        val row = db.getEntry(action.path)
        val prevHash = row?.remoteHash
        // gkrost/unidrive-cli#57: a modify is based on the version the row records (or [replaces]): the provider refuses it when
        // the cloud item has changed since (Dropbox writes against its rev, S3 sends If-Match, Internxt compares its token).
        val ifMatch = if (action.remoteId == null) null else writeGuard(replaces, row)
        val sent = statBeforeUpload(localPath)
        // gkrost/unidrive-cli#394: the file's trail through the upload; the retries are this process's earlier failed attempts.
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
        // The bandwidth cap is charged for the bytes the upload reports; null when the transfer is not paced.
        val meter = currentTransferMeter()
        val result =
            try {
                // UD-366: action.remoteId carries the existing remote UUID for MODIFIED uploads;
                // null for NEW. Internxt routes through PUT /files/{uuid} when non-null.
                provider.upload(localPath, remotePath, existingRemoteId = action.remoteId, ifMatchETag = ifMatch) { transferred, total ->
                    meter?.movedTotal(transferred)
                    reporter.onTransferProgress(action.path, transferred, total)
                    // TRACE: one line per FILE_TRACE_STEP_BYTES of progress, and the last one, not one per chunk.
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
        fileTally.noteSuccess(action.path); db.noteHydrationAccesses(mapOf(action.path to System.currentTimeMillis())) // gkrost/universal-drive-core#1250: the upload carried a write: it is the access
        // The eventually-consistent delta feed may not list this just-written remote
        // item on the next full enumeration; mark it so the absence sweep defers its
        // deletion verdict instead of reaping + re-uploading in a loop. Marked by
        // the REMOTE path because the absence sweep reasons in the remote namespace.
        markRecentlyUploaded(remotePath)
        // archive#337/#148: the row records the file's stats as they were BEFORE the
        // transfer. A write that lands while the upload is in flight must stay
        // visible to the next scan (which re-uploads it); recording the
        // post-upload mtime of a changed file would absorb the edit into the
        // baseline and it would never be sent.
        val afterUpload = statBeforeUpload(localPath)
        if (afterUpload != null && sent != null && afterUpload != sent) {
            log.debug(
                "Upload: {} changed while it was being uploaded; keeping the pre-upload watermark so the next scan re-plans it",
                action.path,
            )
        }
        val mtime = sent?.first ?: afterUpload?.first ?: Files.getLastModifiedTime(localPath).toMillis()
        val size = sent?.second ?: afterUpload?.second ?: Files.size(localPath)
        // #567: the hash of the sent bytes (hashless providers) is a read of the file, and the row a durable commit: neither
        // on the event loop. The call returns once the row is committed, as the plain upsert did.
        transferRows.upsertEntry(
            row?.takeIf { result.keptBoth }?.let { keptBesideCopy(action.path, it, result, mtime, size) }
                ?: uploadedEntry(action, result, mtime, size).let { withSentHash(it, localPath, sent, result.sentSha256) }, // archive#396: hashless providers get the SHA-256 of the bytes just sent
        )
        FileEvents.event(
            FileEvents.Phase.UPLOAD_CONFIRMED,
            action.path,
            bytes = result.size,
            tally = fileTally,
            extra = listOf("kept_both" to result.keptBoth),
        )
        // UD-113: success path. Failure path emits inside the try/catch above.
        auditLog?.emit(
            action = "Upload",
            path = action.path,
            size = size,
            oldHash = prevHash,
            newHash = result.hash,
            result = "success",
        )
    }

    // gkrost/unidrive-cli#57/#507: the token a modify hands the provider as ifMatchETag, the rule of SyncEntry.ifMatchFor: the version
    // the plan saw ([replaces], else the row's); a content hash only for a provider without versions of its own, whose hash is its
    // token. OneDrive's eTag is sent, so a version saved in the cloud after the scan is refused (kept both) instead of overwritten.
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
        // archive#115: persist the canonical remote path so the next sync's
        // delta (keyed at the canonical) matches this row by effective
        // remote path — no re-upload, no spurious MoveLocal.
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
        // gkrost/unidrive-cli#414: the upload answer is one of the two answers the download hint comes from;
        // with it on the row, a download of this file after a restart skips the metadata call.
        storedObject = result.storedObject,
    )

    // #507: the provider refused the replace and kept both (OneDrive): the newer cloud version stays at the path, and the local bytes
    // landed as result.path. The row keeps the version it records with the sent stats, so the next pass downloads the newer
    // version here and the copy beside it; recording the copy's identity here would attribute it to this path.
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

    /**
     * gkrost/unidrive-cli#57: the provider refused a guarded write: the item changed in the cloud after the plan (a modify), or a
     * create met an item at the path. As OneDrive and Internxt do with their own collisions, the content decides: an item that
     * holds the local bytes already is adopted, and nothing is sent; any other, or one that cannot be compared, is kept, and
     * the local file becomes a keep-both copy beside it, the conflict of a file changed on both sides. A path that is gone,
     * or a folder, leaves the refusal standing: the next pass plans it again from a fresh listing.
     */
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

    // The provider's content hash, else its own proof (Internxt); whatever cannot be compared holds other bytes, the safe side.
    private suspend fun holdsLocalBytes(
        item: CloudItem,
        localPath: Path,
    ): Boolean =
        try {
            // #436: a read of the whole file, so off the event loop (the other transfers run on it).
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
        // archive#115: action.fromPath / action.path are REAL-LOCAL (DB + resolveLocal
        // ops below key on them). The REMOTE move runs in the canonical
        // namespace: source = source row's `remotePath ?: fromPath`, dest =
        // action.remoteTarget ?: action.path. Non-aliased rows have remotePath
        // null and remoteTarget null → identical to pre-archive#115 behaviour.
        val oldEntry = db.getEntry(action.fromPath)
        val remoteFrom = oldEntry?.remotePath ?: action.fromPath
        val remoteTo = action.remoteTarget ?: action.path
        // UD-753: per-operation log at the engine (was repeated across provider services).
        log.debug("Move: {} -> {} (remote {} -> {})", action.fromPath, action.path, remoteFrom, remoteTo)
        val isFolder = oldEntry?.isFolder ?: false
        val result =
            try {
                // archive#402: aim the move at the twin the row tracks, not at whichever
                // same-named sibling getMetadata's path lookup finds first. [action.remoteId] is a cloud id: a
                // pending row has none and is never planned for a remote move (gkrost/unidrive-cli#845).
                provider.moveById(action.remoteId, remoteFrom, remoteTo, oldEntry?.moveToken)
            } catch (e: Exception) {
                (e as? org.krost.unidrive.NameRefusedException)?.let { db.markNameBlocked(action.fromPath, it.reason, it.sibling) }
                auditLog?.emit(action = "Move", path = action.path, fromPath = action.fromPath, result = "failed:${e.javaClass.simpleName}: ${e.message}")
                throw e
            }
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
        // A rename does not touch the bytes: a moved file keeps its row's local baseline rather than the
        // destination's, so a file paired with the wrong delete differs from it on the next scan and is
        // uploaded then instead of looking in sync.
        val baseline = oldEntry?.takeIf { !isFolder }
        db.deleteEntry(action.fromPath)
        // UD-901d: renamePrefix() must run BEFORE the destination upsert.
        // renamePrefix's UD-901c cleanup phase deletes every row at the
        // new prefix (including `newPrefix.removeSuffix("/")` — the folder
        // root row itself) to clear out pre-existing LocalScanner UD-901
        // placeholder rows that would otherwise collide with the UPDATE.
        // If we upserted first and renamed second, the cleanup would wipe
        // the canonical destination row we just wrote, leaving the moved
        // folder with no remoteId/metadata in state.db — every subsequent
        // scan would treat the folder as untracked and try to re-create
        // it remotely. Upserting AFTER the rename keeps cleanup honest
        // and the canonical row intact.
        if (isFolder) {
            db.renamePrefix(action.fromPath, action.path)
        }
        db.upsertEntry(
            SyncEntry(
                path = action.path,
                // archive#115: persist the canonical remote destination so the next
                // sync's delta (canonical-keyed) matches this row by effective
                // remote path.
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
                // archive#396: a rename does not touch the bytes, so the recorded local hash stays valid.
                localHash = oldEntry?.localHash,
            ),
        )
        // UD-113: success path for the remote-side rename/move.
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
        val oldLocal = placeholder.resolveLocal(action.fromPath)
        val newLocal = placeholder.resolveLocal(action.path)
        // archive#424: updateRemoteEntries re-keys a renamed item's row to its new path (by remote id) before
        // Pass 1 runs, so the row is usually no longer at fromPath. Look it up by id too, or its
        // hydration and local baseline are lost and the moved file reads as an unhydrated stub.
        val oldEntry = db.getEntry(action.fromPath) ?: db.getEntryByRemoteId(action.remoteItem.id)
        val isFolder = action.remoteItem.isFolder
        var createdStub = false
        var displaced = false

        if (!Files.exists(oldLocal, java.nio.file.LinkOption.NOFOLLOW_LINKS) &&
            Files.exists(newLocal, java.nio.file.LinkOption.NOFOLLOW_LINKS)
        ) {
            // archive#424: the source is gone and the destination is already there: the item was moved already
            // (by its folder's move, or by hand). Its bytes (hydrated content, or a local edit not yet
            // uploaded) are the user's: never recreate a placeholder over them. Update the rows only.
            LogPath.info(log, "Move of {} -> {}: already at the destination, rows updated only", LogPath.hashed(action.fromPath), LogPath.hashed(action.path))
        } else {
            // Suppress both old and new paths to avoid echo events from the move
            withEchoSuppression(action.fromPath) {
                withEchoSuppression(action.path) {
                    Files.createDirectories(newLocal.parent)
                    if (Files.exists(oldLocal)) {
                        displaced = moveKeepingOccupant(action.path, oldLocal, newLocal)
                    } else if (!isFolder) {
                        // Neither end exists: there are no local bytes a placeholder could overwrite.
                        placeholder.createPlaceholder(action.path, action.remoteItem.size, action.remoteItem.modified)
                        createdStub = true
                    } else {
                        Files.createDirectories(newLocal)
                    }
                }
            }
        }

        if (guard.isReadOnlyPath(action.path)) pruneUntrackedShell(action.fromPath)
        // A namespace root (the trash's, the backups') moved aside: the merge moved its rows, all of them, and what is at its
        // old place now is the live folder that took its name.
        val rowsMoved = org.krost.unidrive.engine.PlacedNamespace.isRootId(action.remoteItem.id)
        if (rowsMoved && db.getEntry(action.fromPath)?.isFolder == true && !Files.exists(oldLocal)) {
            withEchoSuppression(action.fromPath) { Files.createDirectories(oldLocal) }
        }
        if (!rowsMoved) db.deleteEntry(action.fromPath)
        // UD-901d: renamePrefix() must run BEFORE the destination upsert —
        // see applyMoveRemote for the full rationale. Same bug class:
        // renamePrefix's UD-901c cleanup deletes the destination root row
        // it doesn't know was meant to be canonical.
        if (isFolder && !rowsMoved) {
            renameFolderRowsKeepingMerged(action.fromPath, action.path)
        }
        // A displaced file left its row (it was the destination's) with a baseline that does not describe the moved
        // bytes: they are fetched again, or read as an edit, by the next pass instead of being taken for synced.
        val fromCloud = entryFromCloudItem(action.remoteItem, action.path, !createdStub && !displaced && oldEntry?.isHydrated == true)
        db.upsertEntry(
            if (oldEntry == null || createdStub) {
                // A fresh stub (or no earlier row): the baseline is what is on disk now, unhydrated for a stub.
                fromCloud
            } else {
                // archive#424: keep the local baseline the row had. The bytes moved unchanged, and a local edit
                // that has not been uploaded yet must still read as modified on the next scan; taking the
                // baseline from disk here would mark that edit as synced and it would never go up.
                fromCloud.copy(
                    localMtime = oldEntry.localMtime,
                    localSize = oldEntry.localSize,
                    localHash = oldEntry.localHash,
                )
            },
        )
        // The upsert above settles a name block (a new name does), and the merge marked this row by its new name just before: a remote
        // rename into a name the provider's clients refuse is marked again, so it is reported on this pass and not on a later delivery.
        provider.existingNameIssue(action.path)?.let { db.markNameBlocked(action.path, it, null) }
        db.clearPendingLocal(action.path)
    }

    /**
     * archive#1046: moves [oldLocal] to [newLocal] without destroying what is at the destination. A file there (a local file
     * that is new on both sides: the remote renamed `a` to `b` while an unsynced `b` of the same size exists, which the
     * reconciler adopts and then turns into this move) is the user's: it is kept as a conflict copy, as for any file
     * changed on both sides, and the next scan uploads it. A folder there can only be replaced while it is empty. The
     * item's own file under a name that differs by case is no occupant (case-insensitive file systems). Returns whether
     * a file was kept aside.
     */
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
        // archive#1086: moveFile renames through a name in between when only the case changes (a case-insensitive file system
        // would treat the plain move as already done).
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

    /**
     * An item that moved into the trash namespace leaves the folders it was in. Those folders were never rows of
     * state.db (the engine used to download an item below a trashed folder without a folder item for it, and made
     * the folders around the file on its own), so once nothing is left in them they are only the shell around a file
     * that is gone, and the next local scan would take each for a new folder of the user's and plan to create it in the
     * cloud. An empty folder without a row, from the old place of the item upwards, goes; one with a row or with
     * anything in it stays.
     */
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

    /**
     * archive#424: [StateDatabase.renamePrefix] first deletes every row at and under the destination (its
     * UD-901c clean-up of pending rows a local scan left there). In a remote folder rename those rows
     * are the descendants updateRemoteEntries has already re-keyed to the new path, with their
     * hydration and local baselines. The rows that track a remote item are put back; only rows without
     * a remote id (pending uploads) stay the clean-up's business. A row the rename itself moved to the
     * same path wins.
     */
    private fun renameFolderRowsKeepingMerged(
        fromPath: String,
        toPath: String,
    ) {
        val merged = db.getEntriesByPrefix(toPath.trimEnd('/') + "/").filter { it.remoteId != null }
        db.renamePrefix(fromPath, toPath)
        for (row in merged) {
            if (db.getEntry(row.path) == null) db.upsertEntry(row)
        }
    }

    private suspend fun applyDeleteLocal(
        action: SyncAction.DeleteLocal,
        // Stats a last-writer-wins decision already compared. Null uses the row's scan baseline.
        observedMtime: Long? = null,
        observedSize: Long? = null,
    ) {
        // Resolved before any branch, so a path outside the sync root is refused whichever way the profile deletes.
        val localPath = placeholder.resolveLocal(action.path)
        // The plan judged this path by its scan baseline. A file whose stats moved off the baseline (an edit
        // that landed while the delete waited — the streaming drain can come a whole remote gather later) is
        // not the file the cloud deleted: its edit is kept aside as a conflict-local copy and uploaded, and
        // the trash never touches it. A folder with such an edited file below is kept whole; its delete
        // re-plans on the next pass, where the scan reports the edit. A copy already moved aside by a child
        // delete of this same pass counts too: that child's row is tombstoned, so the folder walk misses it,
        // and a recursive delete would be the only remaining copy when the best-effort upload failed.
        val row = db.getEntry(action.path)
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
                )?.also { editsKeptAside.add(it) }
            }
        if (keptLocalEdit == null && Files.isDirectory(localPath)) {
            // The plan walked this folder at plan time; a file created since, or a subtree the walk could not
            // read, is invisible to the DB-row re-check above (#451). Walk the folder again now: anything on
            // disk the scan never reports (excluded, ignored, blocked, without a tracked row) holds the folder,
            // the way an unreported member does at plan time, and the delete re-plans on the next pass against
            // a fresh scan.
            val unreported = firstUnreportedLocalEntry(syncRoot, action.path, trackedRowsUnder(action.path), ::skippedByScan)
            if (unreported != null) {
                if (unreported == action.path) {
                    LogPath.warn(log, "Not deleting {}: the folder cannot be walked; the delete is retried on the next sync", LogPath.hashed(action.path))
                } else {
                    LogPath.warn(log, "Not deleting {}: {} below it is not tracked; the delete is retried on the next sync", LogPath.hashed(action.path), LogPath.hashed(unreported))
                }
                reporter.onWarning("Skipped delete of ${action.path}: it holds content the plan does not track")
                rememberUnappliedRemoteChange(action)
                return
            }
        }
        if (keptLocalEdit == null) {
            withEchoSuppression(action.path) {
                if (trashManager != null) {
                    trashManager.trash(action.path)
                } else if (useTrash) {
                    Trash.trash(localPath)
                } else {
                    placeholder.deleteLocal(action.path)
                }
            }
        }
        // The cloud cascaded a delete to us; flip the DB row to TRASHED rather
        // than hard-delete so recovery can answer "what was recently deleted?"
        // with one SELECT. Pre-redesign rows without a real remote_id fall
        // back to hard delete (nothing to tombstone).
        val priorEntry = db.getEntry(action.path)
        val remoteId = priorEntry?.remoteId
        if (remoteId != null) {
            db.setStatusTrashed(remoteId)
        } else {
            db.deleteEntry(action.path)
        }
        // #98: a provider that reports a deleted folder alone (Dropbox, OneDrive delta) cascades here
        // as ONE DeleteLocal for the folder. Its rows below would stay alive for a folder gone on both
        // sides, and the next pass would read them as local deletes of unchanged remote items —
        // planning DeleteRemote for what the cloud already deleted, or what the user restored from its
        // trash. The mount flips the subtree; the mirror does the same. The update touches only rows
        // still EXISTS, and a follow-up action of this same pass finds its row already tombstoned and
        // no-ops (deleteEntry keeps tombstones).
        if (priorEntry?.isFolder == true) {
            db.markDescendantsDeleted(action.path)
        }
        // The kept edit goes up in this pass, not on the next one (the plan was made before the copy existed),
        // the way a download's kept edit does.
        if (keptLocalEdit != null && syncDirection != SyncDirection.DOWNLOAD) {
            uploadKeptLocalEdit(keptLocalEdit, (row?.remotePath ?: action.path).substringBeforeLast('/'))
        }
    }

    // Whether a tracked file below [folderPath] sits off the stats its row recorded at scan time — an edit
    // that landed while the folder's delete waited. Content the scan never reports (excluded, ignored,
    // untracked, pending-upload) keeps the folder at plan time (keepFoldersHoldingUnsyncedLocalContent);
    // this is the tracked-file edit a plan cannot see, because the scan ran before the edit.
    private fun folderHoldsEditSinceScan(folderPath: String): Boolean {
        for (child in db.getEntriesByPrefix(folderPath.trimEnd('/') + "/")) {
            if (child.isFolder || child.remoteId == null) continue
            val childLocal = placeholder.resolveLocal(child.path)
            if (Files.isRegularFile(childLocal) && editedSinceScan(childLocal, child)) return true
        }
        return false
    }

    // The apply-time half of the plan's folder walk (applyDeleteLocal): the alive rows with a remote id below
    // [folderPath]. Everything else the walk finds on disk holds the folder, the way an unreported member does at
    // plan time.
    private fun trackedRowsUnder(folderPath: String): Set<String> =
        db.getEntriesByPrefix(folderPath.trimEnd('/') + "/")
            .filter { it.remoteId != null && it.status == EntryStatus.EXISTS }
            .mapTo(HashSet()) { it.path }

    // The scan's own skip rule, asked by the apply-time folder walk (applyDeleteLocal): excluded, ignored or a
    // blocked NFC twin — the same question keepFoldersHoldingUnsyncedLocalContent asks at plan time.
    private fun skippedByScan(
        path: String,
        isDir: Boolean,
    ): Boolean =
        planExcludePatterns.any { Reconciler.matchesGlob(path, it) } ||
            ignoredByRules(path, isDir) ||
            scanner.isUnderRefusedLocalEntry(path)

    // True when this pass already moved a conflict copy into [folderPath] or below it.
    private fun keptEditUnder(folderPath: String): Boolean {
        val prefix = folderPath.trimEnd('/') + "/"
        return editsKeptAside.any { it == folderPath || it.startsWith(prefix) }
    }

    /**
     * archive#421: true while the remote still has [fromPath], so a delete of a folder a move failed to
     * take something out of stays guarded. A move that failed AFTER the provider applied it (a
     * multi-leg move, the state.db writes) leaves the source gone: re-planning that move then
     * fails with "Item not found" every pass, and guarding the delete on it would keep the
     * folder undeletable forever — the exact non-convergence this guard was added to prevent.
     * With the source gone the move is effectively applied: the delete runs (itself a no-op
     * against the live remote), the rows tombstone, and the reconciler adopts the moved items
     * by id on the next pass.
     */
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

    /**
     * archive#421: true when [action] deletes a folder that a remote move failed to take something out
     * of earlier in this pass. Deleting it now would trash whatever the move left behind (the
     * provider's delete takes the folder's whole subtree with it); the delete and the failed move
     * both re-plan on the next sync instead.
     */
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

    // True when the delete ran; false when a guard held it back (the row stays, the next pass plans it again).
    private suspend fun applyDeleteRemote(action: SyncAction.DeleteRemote, pass1: List<SyncAction>, idx: Int, failedMoves: List<String>): Boolean {
        // UD-113: capture pre-delete row for the audit entry.
        val priorEntry = db.getEntry(action.path)
        // archive#115: DeleteRemote.path is real-local (DB lookup above keys on it).
        // The REMOTE delete target is the row's effective remote path
        // (`remotePath ?: path`). Non-aliased rows have remotePath null →
        // delete at action.path, byte-identical to pre-archive#115.
        val remotePath = priorEntry?.remotePath ?: action.path
        val remoteId = priorEntry?.remoteId
        // UD-753: per-operation log at the engine (was repeated across provider services).
        log.debug("Delete: {} (remote {})", action.path, remotePath)
        var auditResult = "success"
        if (priorEntry?.isFolder == true && folderHoldsUnprovenRemoteContent(remotePath)) return false
        try {
            if (remoteId != null) {
                // archive#402: the row's real cloud uuid addresses the twin the engine
                // actually tracks; path resolution would pick the first of any
                // same-named siblings and could trash the wrong one. The row's kind
                // rides along when the provider takes a typed delete (gkrost/unidrive-cli#634):
                // a folder then skips the file-meta probe a folder can only answer 404.
                batchedDeletes.delete(pass1, idx, failedMoves, remoteId, remotePath, priorEntry.isFolder)
            } else {
                if (refuseCollidedPath(action)) return false
                provider.delete(remotePath)
            }
        } catch (e: ProviderException) {
            // Only a typed already-gone signal (Folder/Item not found) is a
            // safe no-op delete that may fall through and tombstone the row.
            // Every other ProviderException (transient 5xx/429, connection
            // reset, auth, throttle) must re-throw so the row is left untouched
            // and DeleteRemote re-emits on the next sync — otherwise a tombstoned
            // row never re-emits and the remote file is orphaned forever.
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
        // Provider-initiated cloud delete — flip to TRASHED so the row survives
        // as a queryable tombstone. Internxt's `delete` routes through the
        // recycle bin (`POST /storage/trash/add`); a recovery SELECT on TRASHED
        // rows + a batched untrash PATCH is the documented restore path.
        if (remoteId != null) {
            db.setStatusTrashed(remoteId)
        } else {
            // No remote_id on file (pre-redesign synthetic, or stale row that
            // never carried one). Nothing to tombstone — fall through to
            // hard delete so the path doesn't dangle.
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

    // #451: a folder DeleteRemote takes the folder's whole subtree with it, and the plan's view of what lies below
    // is only this pass's delta, which omits every unchanged item. So the apply lists the folder live, all the way
    // down, and lets the delete run only when every live item is proven tracked and unchanged: an alive row with
    // that remote id, not skipped by the scan (excluded, ignored), same size and hash. Anything else — an excluded
    // file, one another device added, one changed since — holds the folder; the tracked children keep their own
    // file-level deletes and the empty-directory reaper removes the folder once its live listing is empty. A
    // listing that fails holds the folder too (not-found excepted: nothing is left to lose).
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

    /**
     * archive#116: fast-bootstrap adopt-on-name-match for a TOP-LEVEL folder. Returns true
     * when the folder's name already exists at the remote root and the state.db row
     * was adopted (capturing the existing remoteId) — the caller then SKIPS the
     * CreateRemoteFolder, avoiding the 409 the mkdir would otherwise hit.
     *
     * Scope is deliberately narrow: only single-segment paths (drive-root children),
     * which is exactly the spurious-mkdir set the issue's evidence shows. Nested
     * folders fall through to the normal create — their parent was either adopted
     * (so the create lands under it) or created this run.
     */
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

    // archive#116: the single path segment of a drive-root child, or null when the path
    // is the root itself or nested deeper than one level (adopt-on-match is
    // top-level-only — see adoptExistingTopLevelFolder).
    private fun topLevelFolderName(remotePath: String): String? {
        val trimmed = remotePath.trim('/')
        if (trimmed.isEmpty() || trimmed.contains('/')) return null
        return trimmed
    }

    // archive#116: lazily list the remote root's direct child folders once per run and
    // index them by name. A failed listing caches an empty map so we don't retry
    // per folder — falling back to the pre-fix mkdir (which 409s, but is no worse
    // than before the fix).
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
                    // Never swallow cancellation as a listing failure: doing so would
                    // cache an empty map and let a shutdown/cancel pass fall through to
                    // issuing mkdirs (remote writes during teardown, the 409s this avoids).
                    throw e
                } catch (e: Exception) {
                    log.warn(
                        "#116 fast-bootstrap: root-children listing failed ({}); " +
                            "matching top-level folders will fall back to mkdir (may 409).",
                        e.message,
                    )
                    emptyMap()
                }
            remoteTopLevelByName = byName
            byName
        }
    }

    private suspend fun applyCreateRemoteFolder(action: SyncAction.CreateRemoteFolder) {
        // archive#115: REMOTE create target = remoteTarget ?: path; LOCAL mtime read
        // uses action.path. Non-aliased: remoteTarget null → identical to today.
        val remotePath = action.remoteTarget ?: action.path
        // archive#116: under fast-bootstrap the pre-existing cloud tree is invisible to
        // the planner, so the local scanner emits a CreateRemoteFolder for every
        // top-level local folder — including ones whose name already exists on the
        // remote, each of which then 409s. Adopt-on-name-match: if the matching
        // remote folder already exists, register its remoteId and skip the mkdir.
        if (fastBootstrapActive && adoptExistingTopLevelFolder(action, remotePath)) {
            return
        }
        if (implicitFolders.defer(action)) return
        val result =
            try {
                provider.createFolder(remotePath)
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                // archive#531: under a fast-bootstrap-adopted cursor the pre-existing cloud tree is
                // invisible to state.db, so the planner emits mkdir-remote for folders that exist
                // remotely (a second device, a lost row) and each one fails with 409
                // nameAlreadyExists — the same failure, run after run. Resolve it here: when the
                // create fails because the folder is already there, adopt the existing folder's
                // remote identity instead of failing the run, at any depth and on any run.
                // Anything else rethrows.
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
                    // The upsert keeps a deferred delete when the adopted folder reuses its remote id.
                    // That mark would remove the folder on a later pass, after the edit it protected is synced.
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
        // The upsert keeps a deferred delete when the recreated folder reuses its remote id.
        // That mark would remove the folder on a later pass, after the edit it protected is synced.
        db.clearPendingLocal(action.path)
        // UD-113: success path.
        auditLog?.emit(
            action = "CreateRemoteFolder",
            path = action.path,
            result = "success",
        )
    }

    /**
     * archive#123: applies a contiguous run of CreateRemoteFolder actions with bounded concurrency.
     *
     * The run is split into depth-ordered batches (see [createFolderBatches]); each batch runs
     * concurrently under a [concurrency]-permit semaphore, and the next batch starts only after
     * the current one fully drains — that barrier preserves the parent-before-child invariant
     * (a child folder is always one level deeper than its parent, so its parent's create is in an
     * earlier batch and has completed).
     *
     * Partial-failure tolerance (mirrors the per-action sequential path): a single createFolder
     * failure is logged + recorded and the rest of the plan continues. A folder whose parent's
     * create failed in an earlier batch is skipped (its create cannot succeed without the parent)
     * and counted as a failure too, so the count surfaced to the caller reflects the real damage.
     *
     * @return the number of folders in this run that failed (or were skipped due to a failed parent).
     */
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
                            log.error(
                                "Authentication failed, stopping sync: {}: {}{}",
                                e.javaClass.simpleName,
                                e.message,
                                org.krost.unidrive.requestIdSuffix(e),
                                e,
                            )
                            throw e
                        } catch (e: CancellationException) {
                            // A sibling's auth failure or a stop cancels this create; it did not fail.
                            throw e
                        } catch (e: Exception) {
                            failedPaths.add(normalizeTrackedPath(action.path))
                            failures.incrementAndGet()
                            passOneFailures.incrementAndGet()
                            // archive#530: one WARN line, the stack trace at DEBUG.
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

    // Internal for the refused-case-collision test.
    internal suspend fun applyConflict(action: SyncAction.Conflict) {
        LogPath.warn(log, "Conflict on {}: local={}, remote={}", LogPath.hashed(action.path), action.localState, action.remoteState)

        // The reconciler refuses a case collision (two local paths that differ only by case) as a
        // conflict with local NEW, remote unchanged and no remote item. Nothing is transferred under
        // either policy: last-writer-wins would take the missing remote mtime as "local wins" and
        // upload, and on a case-insensitive remote the second member overwrites the first's content.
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
            ConflictPolicy.LAST_WRITER_WINS -> applyLastWriterWins(action)
        }
    }

    // archive#738: the stamp carries seconds, and keepBothCopyPath adds a " (2)" counter when the name is
    // still taken, so a second conflict on the same file never lands on the first one's copy.
    private fun conflictStamp(): String =
        java.time.format.DateTimeFormatter
            .ofPattern("yyyyMMdd'T'HHmmss")
            .withZone(conflictClock.zone)
            .format(Instant.now(conflictClock))

    private suspend fun applyKeepBoth(action: SyncAction.Conflict) {
        val timestamp = conflictStamp()

        val localPath = placeholder.resolveLocal(action.path)
        // The side copy holds the user's OWN edit, so it is named "conflict-local".
        // Keeping the user's edit on a side path (rather than the canonical path)
        // means a later delete of the canonical path by another actor reaps the
        // remote-derived canonical — NOT the user's surviving edit. The canonical
        // path becomes the remote version (the tracked entity).

        if (action.remoteItem != null && !action.remoteItem.deleted) {
            // Both sides diverged: preserve the local edit as a side copy, then
            // let the remote take the canonical path.
            var keptCopyPath: String? = null
            if ((action.localState == ChangeState.NEW || action.localState == ChangeState.MODIFIED) &&
                Files.exists(localPath)
            ) {
                // A name is taken when anything exists there locally (a dangling link counts) or a row
                // tracks it (a copy whose local file is gone but whose remote twin is still tracked).
                val conflictPath =
                    keepBothCopyPath(action.path, timestamp) { candidate ->
                        val p = placeholder.resolveLocal(candidate)
                        Files.exists(p, java.nio.file.LinkOption.NOFOLLOW_LINKS) || db.getEntry(candidate) != null
                    }
                val conflictLocal = placeholder.resolveLocal(conflictPath)
                // Move the user's edit aside under the conflict-local name. It is uploaded in this same
                // pass (below) and tracked at its own path, so a later delete of the canonical cannot
                // reap the user's recoverable copy of their own work.
                // archive#738: no REPLACE_EXISTING. An existing target is a bug, never something to overwrite: the
                // move then throws, the conflict fails, and the canonical (the user's edit) stays untouched.
                withEchoSuppression(conflictPath) {
                    Files.move(localPath, conflictLocal)
                }
                keptCopyPath = conflictPath
            }
            // The remote version takes the canonical path and becomes the tracked
            // entity (real bytes, not a NUL stub).
            applyCreatePlaceholder(
                SyncAction.CreatePlaceholder(action.path, action.remoteItem, shouldHydrate = !action.remoteItem.isFolder),
            )
            // archive#694: the side copy goes up in this pass, not on the next one (the plan was made before the copy
            // existed). Best effort: a failed upload leaves the copy local-only, and the next scan uploads it.
            if (keptCopyPath != null && syncDirection != SyncDirection.DOWNLOAD) {
                // archive#115: keptCopyPath is real-local. Under a locale alias (/Bilder <-> /Pictures) the copy
                // belongs next to the canonical remote file, as the reconciler's own Upload would target it.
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
            // UD-222: remote wins the conflict — download real bytes, not a NUL stub.
            applyCreatePlaceholder(
                SyncAction.CreatePlaceholder(action.path, action.remoteItem, shouldHydrate = !action.remoteItem.isFolder),
            )
        } else if (action.remoteState == ChangeState.DELETED && Files.exists(localPath)) {
            // archive#115: the kept file goes back to its row's canonical remote path, never the
            // real-local alias path — an upload to /Bilder/x.jpg would build a /Bilder tree in the
            // cloud and the upsert below (applyUpload's) would drop the row's alias. remotePathOf
            // resolves row.remotePath ?: nearest aliased ancestor ?: path; for a non-aliased row it
            // equals action.path, so remoteTarget stays null and nothing changes for it.
            val canonicalTarget =
                db.getEntry(action.path)?.let { row ->
                    remotePathOf(action.path, row).takeIf { it != action.path }
                }
            applyUpload(SyncAction.Upload(action.path, remoteTarget = canonicalTarget), resolveRefusal = false)
        }
    }

    private suspend fun applyLastWriterWins(action: SyncAction.Conflict) {
        val localPath = placeholder.resolveLocal(action.path)
        // One read of the local stats, before the decision and before the conflict log copies the loser: the delete
        // below judges these same bytes, so a write that lands after the copy is not taken for one of them.
        val attrs = if (Files.exists(localPath)) Files.readAttributes(localPath, BasicFileAttributes::class.java) else null
        val localMtime = attrs?.lastModifiedTime()?.toInstant()
        val remoteMtime = action.remoteItem?.modified

        val remoteWins =
            when {
                localMtime == null -> true
                remoteMtime == null -> false
                else -> remoteMtime.isAfter(localMtime)
            }

        val loserFile = if (remoteWins && Files.exists(localPath)) localPath else null
        // #768: what the conflict log backed up. Without a log the placement below keeps the loser aside itself.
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
            // gkrost/unidrive-cli#97: the local bytes lost (the conflict log keeps them): fetch the cloud's even when the
            // sizes are equal, where the adoption would otherwise take the local bytes for the remote's.
            applyCreatePlaceholder(
                SyncAction.CreatePlaceholder(action.path, action.remoteItem, shouldHydrate = true),
                localBytesLost = true,
                lostBytesBackedUp = backedUp,
            )
        } else if (remoteWins && action.remoteItem?.deleted == true) {
            // A tombstone that is the newer writer IS the newer write: the delete applies (Internxt tombstones
            // carry modificationInstant, so a delete can be the last writer). Without this branch neither side
            // ran: the row stayed unchanged, and the next pass planned an upload against the gone item.
            // applyDeleteLocal tombstones or drops the row, so nothing is left to re-plan.
            if (Files.exists(localPath)) {
                // The decision already saw these bytes. Comparing the delete against the older synced
                // baseline would keep that same edit aside and upload it under a conflict name.
                val judged = attrs?.takeIf { it.isRegularFile }?.let { it.lastModifiedTime().toMillis() to it.size() }
                applyDeleteLocal(SyncAction.DeleteLocal(action.path), judged?.first, judged?.second)
            } else {
                val row = db.getEntry(action.path)
                val remoteId = row?.remoteId
                if (remoteId != null) db.setStatusTrashed(remoteId) else db.deleteEntry(action.path)
            }
        } else if (!remoteWins && Files.exists(localPath)) {
            // UD-366: conflict-loser is the remote — overwrite it in place rather than
            // POSTing a duplicate. action.remoteItem is non-null on this branch because
            // remoteWins=false implies a remote modification was the conflict trigger.
            // gkrost/unidrive-cli#57: guarded by the version that lost, the conflict's, not the older one the row records.
            // A tombstone the local edit out-writes is not a version to replace in place (the item is gone):
            // the upload goes up as a new item, as the keep-both branch uploads over a remote delete.
            val replacedRemote = action.remoteItem?.takeUnless { it.deleted }
            applyUpload(
                SyncAction.Upload(action.path, remoteId = replacedRemote?.id),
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
        // archive#115: when the action's local [path] differs from the remote item's
        // canonical path, this is a locale-aliased row — persist the canonical
        // as remotePath so the next delta matches by effective remote path.
        // Equal paths (the universal case) leave remotePath null → byte-identical.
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

    // archive#396: for a provider with no remote content hash (Internxt), record the SHA-256 of the
    // bytes the engine itself just wrote (download) or sent (upload). LocalScanner uses it to
    // recognise a file whose mtime was bumped by something else (shell handler, indexer,
    // antivirus) as unchanged instead of planning a redundant re-upload. When the item has
    // a remote hash the scanner compares against that instead.
    //
    // The hash is kept only if the file still has the mtime and size the row records, so a
    // write that lands while we are hashing cannot turn the new bytes into the tracked
    // baseline. Any read failure just leaves the hash null (today's mtime+size behaviour).
    private suspend fun withLocalHash(entry: SyncEntry): SyncEntry {
        if ((provider.hashAlgorithm() != null && !entry.remoteHash.isNullOrEmpty()) || entry.isFolder) return entry
        val mtime = entry.localMtime ?: return entry
        val size = entry.localSize ?: return entry
        return offLoop { withLocalHash(entry, placeholder.resolveLocal(entry.path), mtime, size) }
    }

    // gkrost/unidrive-cli#567: a read of a whole file (the SHA-256 of a download, of a sent file, the integrity check) runs
    // on an IO thread, not on the engine's event loop, which also runs the other transfers and their HTTP pipeline. It is
    // not cancellable once started: the bytes are placed or sent, and the row that follows must still be written, as it
    // was when the read was a plain call. The caller resumes on its own dispatcher (the loop), so a manual batch it owns
    // stays on its thread.
    private suspend fun <T> offLoop(block: () -> T): T = withContext(NonCancellable + offLoopDispatcher) { block() }

    // gkrost/unidrive-cli#436: the snapshot of the local file a download replaces is a copy of the whole file, so it runs
    // on an IO thread like the hashes of #567, as uncancellable as the plain call was. The monitor keeps snapshots and
    // their prunes one at a time, as they were on the loop: a prune that removes an emptied version folder never meets a
    // snapshot of another transfer creating one beside it.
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

    // gkrost/unidrive-cli#1018 item 16: the downloaded bytes never replace the upload digest of [before], kept while it names the row's version.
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

    // Same guard for a copy of the bytes that is not the sync-root file — the cache copy a
    // hydration downloaded or a write-back was uploaded from. The row records that copy's
    // stats, so the hash must describe that copy and be dropped if it changes mid-hash.
    // archive#560 U3: shared with the mount front-end, see [Transfers.withLocalHash].
    internal fun withLocalHash(
        entry: SyncEntry,
        local: Path,
        mtime: Long,
        size: Long,
    ): SyncEntry = Transfers.withLocalHash(entry, local, mtime to size, provider.hashAlgorithm(), log)

    // mtime and size of a file about to be uploaded, or null when it cannot be read.
    private fun statBeforeUpload(local: Path): Pair<Long, Long>? = Transfers.statBeforeUpload(local)

    // See [Transfers.withSentHash] (archive#337/#148: hash only the bytes that were sent).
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

    // #22: whether the sync root holds a folder at [remotePath], spelled exactly so: a file system that folds case answers
    // for any spelling, and a scope root spelled otherwise than the local folder is the typo case, not a folder to create.
    private fun isLocalFolderAt(remotePath: String): Boolean {
        val local = safeResolveLocalOrNull(syncRoot, remotePath) ?: return false
        if (!Files.isDirectory(local, LinkOption.NOFOLLOW_LINKS)) return false
        val real = runCatching { local.toRealPath(LinkOption.NOFOLLOW_LINKS) }.getOrNull() ?: return false
        return PathNormalizer.nfc(real.toString().replace(real.fileSystem.separator, "/")).endsWith(PathNormalizer.nfc(remotePath))
    }

    private fun buildCanonicalToLocalTopMap(remoteChanges: Map<String, CloudItem>): Map<String, String> {
        val topLevelNames = remoteChanges.keys
            .filter { it.count { c -> c == '/' } == 1 && !remoteChanges[it]!!.deleted }
            .map { it.removePrefix("/") }
            .toSet()
        val aliases = XdgLocaleDirAliases.build(
            remoteTopLevelNames = topLevelNames,
            userDirsOverrides = xdgUserDirsOverrides,
        )
        if (aliases.isEmpty) return emptyMap()
        val rev = HashMap<String, String>()
        for ((localTop, canonical) in aliases.localToCanonicalMap()) {
            if (canonical in rev.values) continue
            if (Files.isDirectory(syncRoot.resolve(localTop))) rev[canonical] = localTop
        }
        return rev
    }

    private fun updateRemoteEntries(remoteChanges: Map<String, CloudItem>) = remoteGather.updateRemoteEntries(remoteChanges)

    // archive#1043: the hydrated file rows whose bytes a planned action is about to replace with the cloud's: a download,
    // or a conflict the cloud side may win. Read before the merge. A renamed file is found by its remote id: the
    // merge re-keys its row to the new name. archive#1045: the row of a local file that is new on both sides (nothing
    // synced yet, a pending upload) is one too: the merge turns it into a row of the cloud's item over the local
    // file's bytes.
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
        val missedIds = fetching.mapNotNullTo(LinkedHashSet()) { (path, item) -> item.id.takeIf { it.isNotEmpty() && path !in byPath } }
        val byId = if (missedIds.isEmpty()) emptyMap() else awaitingContentIdLookup(missedIds)
        return fetching.mapNotNull { (path, item, conflict) ->
            val row = byPath[path] ?: byId[item.id]
            if (row != null && holdsBytesTheCloudDoesNot(row, conflict) && differsFromCloud(row, item)) row to item else null
        }
    }

    private fun holdsBytesTheCloudDoesNot(
        row: SyncEntry,
        conflict: Boolean,
    ): Boolean = (row.isHydrated && !row.isFolder && row.remoteId != null) || (conflict && row.isPendingUpload)

    // Runs after the merge: a row that now carries the cloud's metadata over bytes that are still the old ones. A
    // row that was a pending upload loses its baseline too: the bytes in the file were never the cloud's, so the
    // next scan must read them as an edit of a file waiting for content, not as the old bytes of a synced one.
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

    // archive#108: the plan without its deletes, dropped for this cycle by a daemon-mode safeguard trip.
    private fun withoutDeferredDeletes(actions: List<SyncAction>): List<SyncAction> {
        val kept = actions.filterNot { it is SyncAction.DeleteRemote || it is SyncAction.DeleteLocal }
        log.warn("#108: deferred {} delete action(s) this cycle (daemon-mode safeguard); re-evaluated next sync", actions.size - kept.size)
        return kept
    }

    // UD-236: the end of a refresh pass, which skips Pass 2: its transfers stay pending for the next `apply` or `sync`.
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
            actionCounts = actions.groupingBy { actionLabel(it) }.eachCount(),
            failed = failed,
        )
    }

    private fun movesBytesInPassTwo(action: SyncAction): Boolean = movesBytesInPassTwo(action, placeholder)

    // archive#737: PlaceholderManager kept a local file that was in the way of a remote folder as the
    // conflict copy [copy]. Surface it like a keep-both conflict. A pending upload's row is dropped:
    // its bytes now live at [copy], which the next scan finds and uploads under that name.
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
            if (attempt == maxPendingAttempts) LogPath.warn(log, "{} failed {} times; it is not retried again", LogPath.hashed(action.path), attempt)
            if (!db.setPendingLocal(path, PendingLocal.withAttempts(mark, attempt))) {
                LogPath.warn(log, "Could not mark {} for a later retry: no alive row", LogPath.hashed(action.path))
            }
        } catch (e: Exception) {
            LogPath.warn(log, "Could not mark {} for a later retry: {}: {}", LogPath.hashed(action.path), e.javaClass.simpleName, LogPath.atDebug(e.message))
        }
    }

    // archive#1045: the bytes of [item] did not arrive. The row says so (download pending) and keeps the rest; unlike
    // restoreToPlaceholder this leaves the file system alone: what is at the path is the user's, or nothing.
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
            // UD-253: class name + throwable for diagnostics.
            LogPath.warn(
                log, "Could not restore placeholder for {} after cancel: {}: {}",
                LogPath.hashed(remotePath),
                e.javaClass.simpleName,
                LogPath.atDebug(e.message),
                e,
            )
            return false
        }
    }

    // The DB half of restoreToPlaceholder alone: the row exists again (or is created) marked not hydrated, so the
    // next sync re-attempts. For a download refused by the name itself this is the only half that may run — the
    // stub write would materialise the very name the refusal is about (#287).
    private fun restoreRowToPlaceholder(
        remotePath: String,
        item: CloudItem,
    ) {
        try {
            // UD-222: if no prior DB entry existed (first-time download that failed), create one
            // marked non-hydrated so the next sync re-attempts. Without this, a failed first-time
            // download left zero trace in the DB and the cursor-promotion guard was the only
            // safety net.
            val entry = db.getEntry(remotePath)
            val next =
                entry?.copy(isHydrated = false, remoteSize = item.size, remoteModified = item.modified)
                // A new row records no local stats: whatever is at the path was not written by this engine, and
                // stats taken from it would read as a baseline the retry then trusts to overwrite it (#742).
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

    // The mirror's second line on the download count, the way the mount re-checks it (#80): the provider contract
    // says download throws on a short body, and a provider that breaks it must not have its short file recorded as
    // synced. A mismatch fails the action as the transient fault it is (a chunked response that closed early), so
    // the next pass re-downloads instead of the row keeping a truncated copy as its baseline (#282) — unless the provider
    // confirms the count as the file's size now (a stale row, see confirmsDownloadedSize).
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

    // UD-256: read the persisted `effective_scope` list (TAB-separated, no entries
    // contain TAB — state.db inspection 2026-05-17 confirmed zero paths with
    // control characters). Empty string / missing key both mean "no scope ever
    // persisted" → return empty list (no constraint).
    private fun loadEffectiveScope(): List<String> {
        val raw = scopeState.effectiveScope ?: return emptyList()
        if (raw.isEmpty()) return emptyList()
        return raw.split("\t").filter { it.isNotEmpty() }
    }

    // UD-264: filter `del-remote` actions against the top-level-never-hydrated
    // guard. For each candidate, identify its top-level segment; if state.db
    // has zero rows under that top-level with is_hydrated=1 OR local_mtime
    // IS NOT NULL, the top-level has never been locally hydrated and the
    // delete is dropped (or, with --ignore-top-level-guard, kept but logged).
    // Cache per (top-level, run) so a wide-blast plan doesn't hammer the DB.
    // DeleteLocal is NOT covered here — the guard's purpose is to refuse
    // *cloud-side* deletes triggered by a partial-local-tree reconciliation.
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
        // #287: a refusal by the name itself must not materialise the name — the stub write would hit the very path the local
        // filesystem cannot hold. A scheme refusal (#1352) is the server's property, not the bytes': retried on the next pass,
        // it leaves a stand-in the next pass fills, and is not quarantined below; every other permanent failure writes no
        // stand-in (#1351). A retry costs about two provider requests (drive metadata and bridge-info run first), one WARN and
        // one journal line, per pass per refused file.
        if (reason == org.krost.unidrive.RemoteContentRefusedDownloadException.INSECURE_SHARD_URL_REASON) restoreToPlaceholder(action.path, action.remoteItem) else restoreRowToPlaceholder(action.path, action.remoteItem)
        val remoteId = action.remoteItem.id
        if (reason != org.krost.unidrive.RemoteContentRefusedDownloadException.INSECURE_SHARD_URL_REASON && remoteId.isNotEmpty()) db.setDownloadQuarantine(remoteId, Instant.now())
    }

    // `internxt_strict_names`: a cloud item whose name the provider's official clients would not accept is not
    // materialised — the way their own client skips it. The row is quarantined (the recovery loop and the
    // unhydrated-row plan skip it thereafter) and marked blocked by name, so `uploads.blocked` and the folder list
    // report it and its siblings list on. It is not renamed, not deleted, not uploaded over; the flag clears when
    // the mode goes off and a write settles the row. True when the item was quarantined.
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
            db.markNameBlocked(action.path, e.reason, e.sibling)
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

    // UD-264: append a JSON line to skipped-ops.jsonl. Goes through
    // kotlinx.serialization.json so the output is always valid JSONL even
    // when an action's path contains JSON-special chars (`"`, `\`, newline).
    // PR archive#46 Codex P2 (2026-05-17): the prior hand-built triple-quoted
    // template broke parsing for valid Linux/cloud filenames — failures.jsonl
    // already had ~119 PARSE_ERR entries from the same bug class in
    // logFailure (since built the same way, #216). The audit-of-record observed a
    // path like `/\ninternxt-cli.desktop` in the wild, so this is not
    // hypothetical. No-op if no log path was wired (CLI sets it; tests that
    // don't care leave it null).
    //
    // The JSON-formatting is lifted into [formatSkippedOpJson] so a unit
    // test can exercise nasty paths without going through LocalScanner (which
    // would reject them at the OS-path layer on Windows).
    private fun logSkippedOp(
        action: SyncAction,
        reason: String,
        dryRun: Boolean,
    ) {
        logSkippedOp(actionLabel(action), action.path, reason, dryRun)
    }

    // archive#401 overload: gather-collision records have no SyncAction — the label and
    // path stand in. Same JSONL shape as the action-based entry.
    private fun logSkippedOp(
        label: String,
        path: String,
        reason: String,
        dryRun: Boolean,
    ) {
        if (dryRun) return // a preview records nothing; the callers report a warning instead
        val logPath = skippedOpsLogPath ?: return
        val line = formatSkippedOpJson(label, path, reason, Instant.now())
        appendJournalLine(logPath, line, "skipped-ops journal")
    }

    // UD-297: literally-empty syncRoot detector. Narrow on purpose — any
    // child entry (file, folder, hidden) makes this return false. The
    // broader "high deletion percentage" case is UD-298.
    private fun isSyncRootEffectivelyEmpty(): Boolean {
        if (!Files.exists(syncRoot)) return true
        if (!Files.isDirectory(syncRoot)) return true
        return Files.newDirectoryStream(syncRoot).use { !it.iterator().hasNext() }
    }

    // UD-299: case-insensitive compare on Windows (drive-letter case + NTFS
    // semantics), exact compare elsewhere. Both inputs are already
    // .toAbsolutePath().normalize() so separator and dot-segment normalisation
    // are taken care of.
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
        // gkrost/unidrive-cli#394: the TRACE progress of an upload is written once per this many bytes.
        private const val FILE_TRACE_STEP_BYTES = 4L * 1024 * 1024

        const val CONSECUTIVE_SYNC_FAILURE_HARD_CAP: Int = 20

        /**
         * gkrost/unidrive-cli#439: Pass 1 commits its batch when this many milliseconds have passed since the last commit.
         * A commit is one WAL fsync: a network action (hundreds of ms) gets its own commit, local-only actions share one.
         */
        internal const val PASS1_COMMIT_INTERVAL_MS: Long = 300L

        /** The most actions Pass 1 puts into one batch before it commits, however fast they run. */
        internal const val PASS1_COMMIT_MAX_ACTIONS: Int = 1_000

        // archive#560 U2b: the enumeration's and the gather's constants live in
        // RemoteEnumeration and RemoteGather (see there); these names stay for callers.
        const val ENUMERATE_FAILURE_STREAK_KEY: String = RemoteEnumeration.FAILURE_STREAK_KEY
        const val BULK_REAP_ABSOLUTE: Int = RemoteEnumeration.BULK_REAP_ABSOLUTE
        const val BULK_REAP_FRACTION: Double = RemoteEnumeration.BULK_REAP_FRACTION

        // The remote-shrink trust gate lives in RemoteGather, where the mount's enumeration
        // judges its full listing by the same rule (see RemoteGather.remoteShrinkWarningOrNull).
        const val ENUM_TRUST_MIN_FRACTION: Double = RemoteGather.ENUM_TRUST_MIN_FRACTION
        const val ENUM_TRUST_MIN_BASELINE: Int = RemoteGather.ENUM_TRUST_MIN_BASELINE

        internal fun remoteShrinkWarningOrNull(observedAlive: Int, baseline: Int): String? =
            RemoteGather.remoteShrinkWarningOrNull(observedAlive, baseline)

        @JvmField
        val RECENT_UPLOAD_REAP_GRACE: java.time.Duration = RemoteGather.RECENT_UPLOAD_REAP_GRACE

        const val SCAN_CHECKPOINT_STALE_HOURS: Long = RemoteGather.SCAN_CHECKPOINT_STALE_HOURS

        const val REMOTE_WAKE_DEBOUNCE_MS: Long = 5_000L

        const val STREAMING_RECONCILE_CHANNEL_CAPACITY: Int = 4

        // archive#401: the status collision surface (see RemoteGather).
        const val REMOTE_COLLISIONS_KEY: String = RemoteGather.REMOTE_COLLISIONS_KEY
        const val REMOTE_COLLISION_PATHS_KEY: String = RemoteGather.REMOTE_COLLISION_PATHS_KEY
        const val COLLISION_PATHS_STATUS_LIMIT: Int = RemoteGather.COLLISION_PATHS_STATUS_LIMIT

        // The estimate behind the next full enumeration's ETA (see RemoteEnumeration).
        const val FULL_ENUMERATION_ITEMS_KEY: String = RemoteEnumeration.FULL_ENUMERATION_ITEMS_KEY
        const val FULL_ENUMERATION_FOLDERS_KEY: String = RemoteEnumeration.FULL_ENUMERATION_FOLDERS_KEY
        const val FULL_ENUMERATION_MS_KEY: String = RemoteEnumeration.FULL_ENUMERATION_MS_KEY

        // The cache layout lives in the engine core (HydrationCacheLayout, #265 E1); these delegating statics keep
        // the callers (the daemon and mount commands, their tests) unchanged.
        fun defaultHydrationCacheRoot(): Path = HydrationCacheLayout.defaultHydrationCacheRoot()

        fun hydrationCacheRoot(cacheRoot: Path, cacheKey: String): Path = HydrationCacheLayout.hydrationCacheRoot(cacheRoot, cacheKey)

        fun ignoreRuleFilesRoot(cacheRoot: Path, cacheKey: String): Path = HydrationCacheLayout.ignoreRuleFilesRoot(cacheRoot, cacheKey)

        fun migrateLegacyHydrationCacheRoot(cacheRoot: Path, cacheKey: String) {
            HydrationCacheLayout.migrateLegacyHydrationCacheRoot(cacheRoot, cacheKey)
        }
    }
}

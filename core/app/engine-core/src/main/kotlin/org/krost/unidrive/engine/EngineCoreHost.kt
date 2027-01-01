package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.sync.BandwidthLimits
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.EnumerationTracker
import org.krost.unidrive.sync.HashVerifier
import org.krost.unidrive.sync.HydrationCacheLayout
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.ignore.CacheIgnoreSource
import org.krost.unidrive.sync.ignore.CloudRuleFile
import org.krost.unidrive.sync.ignore.CloudRuleFiles
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.ignore.LocalRuleFiles
import org.krost.unidrive.sync.ignore.RuleFileRows
import org.krost.unidrive.sync.ignore.UploadIgnore
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.nio.file.Path

/**
 * The shared core of one profile: the remote-operation [guard], the [gather], the [enumeration], the hydration-cache
 * layout and the mount's ignore rules. Implements [MountHost] and [EnumerationEntryPoint], so the daemon hangs the mount
 * and the verbs' refresh off it without the mirror engine; [SyncEngine][org.krost.unidrive.sync.SyncEngine] builds one
 * and delegates its shared members to it.
 *
 * A caller that wraps the provider in a read-only decorator passes the same namespace instances in here, so both ask one
 * namespace. `init` refreshes the trash and backups namespaces from state.db, so their roots are known with no pass run.
 *
 * The exclude patterns' glob matcher and accept-or-drop rule are injected from the mirror module (the matcher's cache is
 * shared with the planner), as are the mirror's ignore rules ([guardIgnore]). The gather's two local-root questions
 * (`localTopAliases`, `localFolderExists`) answer "none" by default.
 */
@Suppress("LongParameterList") // the host is the profile's whole shared-core config, one seam per parameter
class EngineCoreHost(
    val provider: CloudProvider,
    val db: StateDatabase,
    // The per-run --sync-path entries (the rescan's pending-row filter) and the standing scope (config sync_path), as the
    // guard takes them.
    private val syncPaths: List<String> = emptyList(),
    private val standingScope: List<String> = emptyList(),
    // The configured exclude_patterns, before the defaults are unioned in and [acceptExcludePatterns] applied.
    private val excludePatterns: List<String> = emptyList(),
    // Verify a hydration download against the remote hash.
    private val verifyIntegrity: Boolean = false,
    // The provider TYPE, for the audited transfer caps (ProviderRegistry) and the log lines.
    private val providerId: String = "",
    private val bandwidthLimits: BandwidthLimits = BandwidthLimits(),
    // The profile's configured transfer budget (key `max_concurrent_transfers`), narrowed to the audited cap.
    private val maxConcurrentTransfersOverride: Int? = null,
    private val maxConcurrentLargeDownloadsOverride: Int? = null,
    // The remote enumeration's bulk-disappearance corroboration guard (profile key `bulk_reap_guard`).
    private val bulkReapGuard: Boolean = true,
    // On a first sync, adopt the remote's current cursor without listing.
    private val fastBootstrap: Boolean = false,
    // The ignore rules of the mount's uploads, read from the hydration cache. Null = off.
    private val mountIgnore: IgnoreSettings? = null,
    // The caller's ignore rules where the host builds none of its own: the mirror engine's over its sync root, which then
    // also own the built-in defaults. Null for a bare mount host.
    private val guardIgnore: UploadIgnoreCheck? = null,
    // Root directory of the hydration cache; null = resolve via XDG_CACHE_HOME (or ~/.cache).
    private val cacheRoot: Path? = null,
    // Per-account namespace of the hydration cache subtree; distinct from [providerId] (the type).
    private val cacheKey: String = providerId,
    // The profile's local root, where a profile converted from a mirror keeps the bytes of rows its scanner
    // wrote; the mirror engine passes its sync root, a mount daemon the profile's root or null.
    private val localRoot: Path? = null,
    // Whether the local file system folds case (NameKey.localFoldsCase with a sync root, else the platform's answer).
    private val localFoldsCase: Boolean = NameKey.platformFoldsCase,
    // The namespaces the caller holds (same instances as the read-only provider decorator's).
    val trashNamespace: TrashNamespace = TrashNamespace(),
    val viewNamespaces: ViewNamespaces = ViewNamespaces.NONE,
    val backupsNamespace: BackupsNamespace = BackupsNamespace(),
    // What a client may ask about the enumeration. The daemon's poller records on the same tracker.
    val enumerationTracker: EnumerationTracker = EnumerationTracker(),
    // Called once after the gather mutates state.db (full=false) and once after a scope transition (full=true);
    // the mount front-end's rescan reports through the same sink (RemoteGather.invalidateView).
    private val viewInvalidationSink: (changedPaths: Set<String>, full: Boolean, moved: List<RemoteGather.RemoteMerge.Move>) -> Unit = { _, _, _ -> },
    // Whether a hydration upload of the path is queued or in flight; guards the enumeration's reap and the wiring.
    private val uploadInFlight: (path: String) -> Boolean = { false },
    // The audit log of mutations, or null when none is configured.
    private val auditLog: AuditSink? = null,
    // The progress hooks of the gather and the wiring; a bare host drops them.
    private val onTransferProgress: (path: String, transferred: Long, total: Long) -> Unit = { _, _, _ -> },
    private val onScanProgress: (count: Int) -> Unit = {},
    private val onWarning: (message: String) -> Unit = {},
    private val onSkippedOp: (label: String, path: String, reason: String, dryRun: Boolean) -> Unit = { _, _, _, _ -> },
    // Canonical top-level remote name -> the locale-aliased local folder. No aliases means identity paths.
    private val localTopAliases: (remoteChanges: Map<String, CloudItem>) -> Map<String, String> = { emptyMap() },
    // Whether the local sync root holds a folder at a remote path. None means no scope root is created.
    private val localFolderExists: (remotePath: String) -> Boolean = { false },
    // The glob matcher of the exclude patterns and the accept-or-drop rule for a configured pattern
    // ([ExcludePatterns.accepted], with its warnings); the guard asks the matcher per row.
    private val matchesGlob: (path: String, pattern: String) -> Boolean,
    private val acceptExcludePatterns: (patterns: List<String>) -> List<String>,
    // The host's logger; the mirror engine passes its own so log lines keep their logger name.
    val log: Logger = LoggerFactory.getLogger(EngineCoreHost::class.java),
) : MountHost,
    EnumerationEntryPoint {
    init {
        // Their roots are known from the rows of an earlier pass.
        trashNamespace.refresh(db)
        backupsNamespace.refresh(db)
    }

    /**
     * The ignore rules of the mount's uploads, or null when [mountIgnore] is off. Rule files are read from the hydration
     * cache; one the cloud holds that the cache does not is downloaded into the ignore-rule-files root, capped at
     * [IgnoreSettings.maxRuleFileBytes]. A larger one, one without a positive size, or one whose download fails or is
     * not the cloud's copy holds its folder back.
     */
    val uploadIgnore: UploadIgnore? =
        mountIgnore?.let { settings ->
            // The rule files' rows are read once per scan, not at each probe.
            val ruleRows = RuleFileRows.of(db)
            UploadIgnore(
                CacheIgnoreSource(
                    HydrationCacheLayout.hydrationCacheRoot(cacheRoot ?: HydrationCacheLayout.defaultHydrationCacheRoot(), cacheKey),
                    rows = ruleRows,
                    inCloud = ruleRows::inCloud,
                    // A never-uploaded row that says its bytes are here: its rule file is kept outside the cache.
                    lost = ruleRows::lost,
                    kept = LocalRuleFiles.under(ignoreRuleFilesRoot(), db, settings.maxRuleFileBytes),
                    fetched =
                        CloudRuleFiles(
                            dir = ignoreRuleFilesRoot(),
                            lookup = ::cloudRuleFile,
                            download = { id, remotePath, destination -> provider.downloadById(id, remotePath, destination) },
                            // No download while paused, and each takes a permit (the guard is built below).
                            transfers = { guard.ruleFileTransfers },
                            maxBytes = settings.maxRuleFileBytes,
                            // The row's hash uses the provider's algorithm. A provider with none, or a hash this
                            // verifier cannot check, is skipped (it returns true) rather than hashed as something else.
                            contentMatches = { file, hash -> HashVerifier.verify(file, hash, provider.hashAlgorithm()) },
                        ),
                ),
                settings,
            )
        }

    // The cloud's copy of the rule file [path], from its row; null when the cloud holds no such file.
    private fun cloudRuleFile(path: String): CloudRuleFile? {
        val row = db.getEntry(path) ?: return null
        val id = row.remoteId ?: return null
        if (row.isFolder) return null
        return CloudRuleFile(
            remoteId = id,
            remotePath = remotePathOf(path, row),
            size = row.remoteSize,
            stamp = "$id|${row.remoteSize}|${row.remoteModified}|${row.remoteHash}",
            contentHash = row.remoteHash,
        )
    }

    // As the mount's remotePathOf: the row's remote path, else the nearest ancestor whose remote path differs plus the
    // local remainder, else the path.
    private fun remotePathOf(
        path: String,
        row: org.krost.unidrive.sync.model.SyncEntry,
    ): String {
        row.remotePath?.let { return it }
        val nfc = PathNormalizer.nfc(path)
        val (ancestor, ancestorRemote) = db.remoteAncestor(nfc) ?: return path
        return ancestorRemote + nfc.substring(ancestor.length)
    }

    private fun ignoreRuleFilesRoot(): Path =
        HydrationCacheLayout.ignoreRuleFilesRoot(cacheRoot ?: HydrationCacheLayout.defaultHydrationCacheRoot(), cacheKey)

    fun writeStagingRoot(): Path =
        HydrationCacheLayout.writeStagingRoot(cacheRoot ?: HydrationCacheLayout.defaultHydrationCacheRoot(), cacheKey)

    // The effective exclude patterns: the built-in defaults plus the configured ones, accepted or dropped by the caller's
    // rule (one implementation, one warn stream).
    private val effectiveExcludePatterns: List<String> =
        acceptExcludePatterns((org.krost.unidrive.sync.DefaultExcludePatterns.PATTERNS + excludePatterns).distinct())

    // The rules the guard asks: the host's own (the mount's), else the caller's (the mirror's). Its exclude branch leaves
    // the built-in defaults to them.
    private val effectiveIgnore: UploadIgnoreCheck? = uploadIgnore ?: guardIgnore

    // The provider's audited limits, looked up by TYPE ([providerId]); null for a host that names none, which then runs
    // at the conservative 4.
    private val providerMetadata = org.krost.unidrive.ProviderRegistry.getMetadata(providerId)

    private val effectiveTransferBudget: Int = effectiveTransferBudget(maxConcurrentTransfersOverride, providerMetadata)

    /**
     * Scope, excludes and the transfer budget, shared by the sync pass and the mount front-end: one daemon-wide
     * semaphore.
     */
    val guard: RemoteOperationGuard =
        RemoteOperationGuard(
            standingScope = standingScope,
            syncPaths = syncPaths,
            // With the ignore rules on, the built-in defaults are theirs (overridable, `!.git`); the profile's own
            // exclude_patterns stay plain patterns.
            excludePatterns =
                if (effectiveIgnore == null) {
                    effectiveExcludePatterns
                } else {
                    effectiveExcludePatterns.filterNot { it in org.krost.unidrive.sync.DefaultExcludePatterns.PATTERNS }
                },
            maxConcurrentTransfers = effectiveTransferBudget,
            // The small-file width of the hydration downloads' budget (the guard's downloadBudget).
            maxConcurrentSmallDownloads = providerMetadata?.maxConcurrentSmallDownloads ?: 4,
            // The large-file width of that budget (uploads keep maxConcurrentTransfers): a profile may narrow the
            // provider's audited cap, never widen it.
            maxConcurrentLargeDownloads =
                minOf(
                    maxConcurrentLargeDownloadsOverride?.coerceAtLeast(1) ?: Int.MAX_VALUE,
                    providerMetadata?.maxConcurrentLargeDownloads ?: 4,
                ),
            matchesGlob = matchesGlob,
            ignore = effectiveIgnore,
            bandwidth = bandwidthLimits.pacers(),
            trash = trashNamespace,
            backups = backupsNamespace,
            views = viewNamespaces,
        )

    // Names that differ only in case are one name where the provider or the local file system folds case. The gather
    // folds its keys by it; the mirror engine reads it for its planner.
    val caseFolds: Boolean = NameKey.foldsCase(provider.caseSensitivity, localFoldsCase)

    /**
     * The remote gather (delta paging, scan staging, cursor, collision rule, absence sweep, scope transition, commit
     * into sync_entries), which the mount's enumeration and the mirror engine share.
     */
    val gather: RemoteGather =
        RemoteGather(
            provider = provider,
            db = db,
            guard = guard,
            options =
                RemoteGather.Options(
                    providerId = providerId,
                    fastBootstrap = fastBootstrap,
                ),
            listener =
                object : RemoteGather.Listener {
                    override fun onScanProgress(count: Int) = this@EngineCoreHost.onScanProgress(count)

                    override fun onWarning(message: String) = this@EngineCoreHost.onWarning(message)

                    override fun onSkippedOp(
                        label: String,
                        path: String,
                        reason: String,
                        dryRun: Boolean,
                    ) = this@EngineCoreHost.onSkippedOp(label, path, reason, dryRun)

                    override fun onViewInvalidated(
                        changedPaths: Set<String>,
                        full: Boolean,
                        moved: List<RemoteGather.RemoteMerge.Move>,
                    ) = this@EngineCoreHost.viewInvalidationSink(changedPaths, full, moved)
                },
            localTopAliases = localTopAliases,
            log = log,
            foldGatherKeys = caseFolds,
            localFolderExists = localFolderExists,
        )

    /** The single-flight remote enumeration and its tracker, on the host's gather. */
    val enumeration: RemoteEnumeration =
        RemoteEnumeration(
            gather = gather,
            db = db,
            tracker = enumerationTracker,
            reapGuards =
                RemoteEnumeration.ReapGuards(
                    uploadInFlight = uploadInFlight,
                    cachePathOf = { resolveCachePath(it) },
                ),
            log = log,
            bulkReapGuard = bulkReapGuard,
        )

    override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult = enumeration.enumerate(reset)

    override suspend fun enumerateOrJoin(reset: Boolean): EnumerateResult = enumeration.enumerate(reset, RemoteEnumeration.JOIN_MAX_WAIT_MS)

    /**
     * Resolves the cache file path of a logical path within the profile's hydration cache. The mount front-end
     * resolves through it ([MountWiring.cachePathOf]), as does the enumeration's reap. The result is normalised
     * and always lies inside the profile's cache folder
     * (`<cacheRoot>/unidrive/hydration/<cacheKey>`); a path that would resolve outside it throws
     * [SecurityException] ([CachePaths.resolveInside]).
     */
    fun resolveCachePath(path: String): Path =
        CachePaths.resolveInside(
            HydrationCacheLayout.hydrationCacheRoot(cacheRoot ?: HydrationCacheLayout.defaultHydrationCacheRoot(), cacheKey),
            path,
        )

    /**
     * What the mount front-end (`MountEngine`, :app:hydration) runs on: this host's guard, gather and enumeration
     * (shared, not copied), cache layout, audit log, progress hooks, logger and [uploadInFlight]. Built once per host.
     */
    override val mountWiring: MountWiring by lazy {
        MountWiring(
            provider = provider,
            db = db,
            guard = guard,
            gather = gather,
            enumeration = enumeration,
            cache = CacheLayout(cachePathOf = { resolveCachePath(it) }, writeStagingRoot = writeStagingRoot()),
            options = MountWiring.Options(syncPaths = syncPaths, verifyIntegrity = verifyIntegrity, localRoot = localRoot),
            auditLog = auditLog,
            onTransferProgress = onTransferProgress,
            uploadInFlight = uploadInFlight,
            log = log,
        )
    }
}

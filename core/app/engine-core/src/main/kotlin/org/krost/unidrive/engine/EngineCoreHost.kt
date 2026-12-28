package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.sync.BandwidthPacer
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
 * The shared core of one profile, as the daemon's mount front-end runs on it (#265 E2): the remote-operation
 * [guard], the [gather], the [enumeration], the hydration-cache layout and the mount's ignore rules — what
 * [SyncEngine][org.krost.unidrive.sync.SyncEngine] used to build itself. Implements [MountHost] and
 * [EnumerationEntryPoint], so the daemon hangs the mount and the verbs' refresh off it without the mirror
 * engine. [SyncEngine][org.krost.unidrive.sync.SyncEngine] builds one of these and delegates its shared
 * members to it; its `init`'s two mirror-only lines (the placeholder guard, the kept-aside hook) stay there.
 *
 * What this host takes injected: the namespaces ([trashNamespace], [backupsNamespace], [viewNamespaces]),
 * the [enumerationTracker], the view invalidation sink and the upload-in-flight predicate — the caller that
 * wraps the provider in a read-only decorator hands the same instances in here, so the two ask one namespace.
 * Its `init` refreshes the trash and backups namespaces from state.db, so the profile's trash and backups
 * roots are known from the rows an earlier pass wrote, with no pass run.
 *
 * The exclude patterns' glob matcher and the accept-or-drop rule for a configured pattern stay in the mirror
 * module (the matcher's compiled-pattern cache is shared with the planner); they are injected. The mirror's
 * own ignore rules are injected as [guardIgnore], so a mirror profile's guard asks them and delegates the
 * built-in defaults to them, exactly as the engine did. The [gather]'s two questions to the local root
 * (`localTopAliases`, `localFolderExists`) answer "no aliases, no local folders" by default; the mirror engine and a
 * mount daemon (`mountCoreHost`, #265 E4) both pass the real answers.
 */
@Suppress("LongParameterList") // the host is the profile's whole shared-core config, one seam per parameter
class EngineCoreHost(
    val provider: CloudProvider,
    val db: StateDatabase,
    // The per-run --sync-path entries (the rescan's pending-row filter) and the profile's standing scope
    // (config sync_path). The same two lists the guard takes.
    private val syncPaths: List<String> = emptyList(),
    private val standingScope: List<String> = emptyList(),
    // The profile's configured exclude_patterns, before the defaults are unioned in and the caller's
    // accept-or-drop rule is applied ([acceptExcludePatterns]). Empty default for a bare host.
    private val excludePatterns: List<String> = emptyList(),
    // Verify a hydration download against the remote hash.
    private val verifyIntegrity: Boolean = false,
    // The provider TYPE, for the audited transfer caps (ProviderRegistry) and the log lines.
    private val providerId: String = "",
    // The engine-level byte-rate cap (config `max_bandwidth_kbps`), null = uncapped.
    private val maxBandwidthKbps: Int? = null,
    // The profile's configured transfer budget (key `max_concurrent_transfers`), narrowed to the audited cap.
    private val maxConcurrentTransfersOverride: Int? = null,
    private val maxConcurrentLargeDownloadsOverride: Int? = null,
    // The remote enumeration's bulk-disappearance corroboration guard (profile key `bulk_reap_guard`).
    private val bulkReapGuard: Boolean = true,
    // UD-223: on a first sync, adopt the remote's current cursor without listing (the gather's and so the
    // enumeration's first pass too).
    private val fastBootstrap: Boolean = false,
    // Ask the provider for shared items too, where it supports that.
    private val includeShared: Boolean = false,
    // archive#660: the ignore rules of the mount's uploads, read from the hydration cache. Null = off.
    private val mountIgnore: IgnoreSettings? = null,
    // The caller's ignore rules where the host builds none of its own: the mirror engine's rules over its
    // sync root (#265 review: on a mirror profile the guard asks them and the built-in defaults are theirs,
    // exactly as main built the guard). Null for a bare mount host.
    private val guardIgnore: UploadIgnoreCheck? = null,
    // Root directory of the hydration cache; null = resolve via XDG_CACHE_HOME (or ~/.cache).
    private val cacheRoot: Path? = null,
    // Per-account namespace of the hydration cache subtree; distinct from [providerId] (the type).
    private val cacheKey: String = providerId,
    // The profile's local root, where a profile converted from a mirror keeps the bytes of rows its scanner
    // wrote; the mirror engine passes its sync root, a mount daemon the profile's root or null.
    private val localRoot: Path? = null,
    // archive#309: whether the profile's local file system folds case; the caller that has a sync root asks
    // it (NameKey.localFoldsCase), a bare host runs the platform's answer.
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
    // archive#301: whether a background hydration upload of the path is queued or in flight. Late-bound in
    // the CLI; the same lambda guards the enumeration's reap and the wiring hands it on.
    private val uploadInFlight: (path: String) -> Boolean = { false },
    // UD-113: the audit log of mutations as an [AuditSink], or null when none is configured.
    private val auditLog: AuditSink? = null,
    // The gather's and the wiring's progress hooks (the mirror engine forwards to its reporter; a bare
    // host drops what nobody listens to).
    private val onTransferProgress: (path: String, transferred: Long, total: Long) -> Unit = { _, _, _ -> },
    private val onScanProgress: (count: Int) -> Unit = {},
    private val onWarning: (message: String) -> Unit = {},
    private val onSkippedOp: (label: String, path: String, reason: String, dryRun: Boolean) -> Unit = { _, _, _, _ -> },
    // archive#115: canonical top-level remote name -> the locale-aliased local folder; the mirror supplies
    // it from its sync root and XDG user dirs. No aliases means identity paths.
    private val localTopAliases: (remoteChanges: Map<String, CloudItem>) -> Map<String, String> = { emptyMap() },
    // #22: whether the local sync root holds a folder at a remote path; the mirror supplies it. None means
    // no scope root is created.
    private val localFolderExists: (remotePath: String) -> Boolean = { false },
    // The glob matcher of the exclude patterns (it stays in the mirror module, whose planner shares the
    // matcher's cache) and the accept-or-drop rule for a configured pattern ([ExcludePatterns.accepted] on
    // the mirror engine, with its warnings); the guard asks the matcher per row.
    private val matchesGlob: (path: String, pattern: String) -> Boolean,
    private val acceptExcludePatterns: (patterns: List<String>) -> List<String>,
    // The host's logger; the mirror engine passes its own so the moved log lines keep their logger name.
    val log: Logger = LoggerFactory.getLogger(EngineCoreHost::class.java),
) : MountHost,
    EnumerationEntryPoint {
    init {
        // The trash and backups namespaces exist as rows in state.db from an earlier pass: their roots are known from the start.
        trashNamespace.refresh(db)
        backupsNamespace.refresh(db)
    }

    /**
     * archive#660: the ignore rules of the mount's uploads, or null when [mountIgnore] is off. The rule files are read
     * from the hydration cache. One the cloud holds (a file row with a remote id) that the cache does not is downloaded
     * on purpose, capped at [IgnoreSettings.maxRuleFileBytes], into the ignore-rule-files root. A larger one, one
     * whose size is not positive, or one whose download fails or is not the cloud's copy, holds its folder back.
     */
    val uploadIgnore: UploadIgnore? =
        mountIgnore?.let { settings ->
            // gkrost/unidrive-cli#1167: the rule files' rows are read once per scan, not once per folder and name at each probe.
            val ruleRows = RuleFileRows.of(db)
            UploadIgnore(
                CacheIgnoreSource(
                    HydrationCacheLayout.hydrationCacheRoot(cacheRoot ?: HydrationCacheLayout.defaultHydrationCacheRoot(), cacheKey),
                    rows = ruleRows,
                    inCloud = ruleRows::inCloud,
                    // gkrost/unidrive-cli#775: a never-uploaded row that says its bytes are here; its rule file is kept outside the cache.
                    lost = ruleRows::lost,
                    kept = LocalRuleFiles.under(ignoreRuleFilesRoot(), db, settings.maxRuleFileBytes),
                    fetched =
                        CloudRuleFiles(
                            dir = ignoreRuleFilesRoot(),
                            lookup = ::cloudRuleFile,
                            download = { id, remotePath, destination -> provider.downloadById(id, remotePath, destination) },
                            // gkrost/unidrive-cli#778: no download while paused, and each takes a permit (the guard is built below).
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

    // archive#660: the cloud's copy of the rule file [path], from its row; null when the cloud holds no such file.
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

    // Same resolution as the mount's remotePathOf: the row's remote path, else the nearest ancestor whose remote
    // path differs from its path plus the local remainder, else the path itself.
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

    // #218: the effective exclude patterns — the built-in defaults union the configured ones, accepted or
    // dropped by the caller's rule ([ExcludePatterns.accepted] on the mirror engine: one implementation,
    // one warn stream).
    private val effectiveExcludePatterns: List<String> =
        acceptExcludePatterns((org.krost.unidrive.sync.DefaultExcludePatterns.PATTERNS + excludePatterns).distinct())

    // The rules the guard asks: the host's own (the mount's, over the hydration cache), else the caller's
    // (the mirror's, over its sync root). The guard's exclude branch delegates the built-in defaults to
    // them, exactly as main combined both into one uploadIgnore.
    private val effectiveIgnore: UploadIgnoreCheck? = uploadIgnore ?: guardIgnore

    // The provider's audited limits, looked up by TYPE ([providerId]); null for a host that names none (a test, or a
    // caller that leaves providerId blank), which then runs at the conservative 4.
    private val providerMetadata = org.krost.unidrive.ProviderRegistry.getMetadata(providerId)

    // issue#72: the transfer budget the guard runs at: the profile's `max_concurrent_transfers` narrowed to the
    // provider's audited cap (a profile may lower the budget, never widen it past the audit), else the audited cap.
    private val effectiveTransferBudget: Int =
        minOf(maxConcurrentTransfersOverride?.coerceAtLeast(1) ?: Int.MAX_VALUE, providerMetadata?.maxConcurrentTransfers ?: 4)

    /**
     * archive#560 U2: scope, excludes and the transfer budget live here, shared by the sync pass and the mount
     * front-end (one daemon-wide semaphore, whatever path the transfers come from).
     */
    val guard: RemoteOperationGuard =
        RemoteOperationGuard(
            standingScope = standingScope,
            syncPaths = syncPaths,
            // archive#660: with the ignore rules on, the built-in defaults are theirs (overridable, `!.git`); the
            // profile's own exclude_patterns stay plain patterns, exactly as before.
            excludePatterns =
                if (effectiveIgnore == null) {
                    effectiveExcludePatterns
                } else {
                    effectiveExcludePatterns.filterNot { it in org.krost.unidrive.sync.DefaultExcludePatterns.PATTERNS }
                },
            maxConcurrentTransfers = effectiveTransferBudget,
            // gkrost/unidrive-cli#392: the small-file width of the hydration downloads' budget (the guard's downloadBudget).
            maxConcurrentSmallDownloads = providerMetadata?.maxConcurrentSmallDownloads ?: 4,
            // gkrost/unidrive-cli#392: the large-file width of the same budget; uploads keep maxConcurrentTransfers.
            // #1323 row 2: the profile's large-file width narrowed to the provider's audited cap (a profile
            // may lower it, never widen it past the audit), else the audited cap.
            maxConcurrentLargeDownloads =
                minOf(
                    maxConcurrentLargeDownloadsOverride?.coerceAtLeast(1) ?: Int.MAX_VALUE,
                    providerMetadata?.maxConcurrentLargeDownloads ?: 4,
                ),
            matchesGlob = matchesGlob,
            ignore = effectiveIgnore,
            bandwidth = maxBandwidthKbps?.let { BandwidthPacer(it.toLong() * 1024) },
            trash = trashNamespace,
            backups = backupsNamespace,
            views = viewNamespaces,
        )

    // archive#309: the profile's case policy: names that differ only in case are one name where the provider or the
    // local file system folds case. The gather folds its keys by it; the mirror engine reads it for its planner.
    val caseFolds: Boolean = NameKey.foldsCase(provider.caseSensitivity, localFoldsCase)

    /**
     * archive#560 U2b: the remote gather — delta paging, the scan staging and the cursor, the collision rule,
     * the absence sweep, the tracked-scope transition and the commit into sync_entries. The mount's enumeration
     * runs on the same gather; the mirror engine passes its progress hooks and its two local callbacks.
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
                    includeShared = includeShared,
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
     * archive#560 U3: what the mount front-end (`MountEngine`, :app:hydration) runs on: this host's guard, gather
     * and enumeration (shared, not copied), its cache layout, its audit log, progress hooks, logger and the
     * late-bound [uploadInFlight]. Built once per host; `frontEnd` keeps the one mount front-end.
     */
    override val mountWiring: MountWiring by lazy {
        MountWiring(
            provider = provider,
            db = db,
            guard = guard,
            gather = gather,
            enumeration = enumeration,
            cachePathOf = { resolveCachePath(it) },
            options = MountWiring.Options(syncPaths = syncPaths, verifyIntegrity = verifyIntegrity, localRoot = localRoot),
            auditLog = auditLog,
            onTransferProgress = onTransferProgress,
            uploadInFlight = uploadInFlight,
            log = log,
        )
    }
}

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
 * Shared profile core: remote-operation [guard], [gather], [enumeration], cache layout, and mount ignore rules.
 * Callers wrapping the provider in a read-only decorator must pass the same namespace instances here.
 */
@Suppress("LongParameterList")
class EngineCoreHost(
    val provider: CloudProvider,
    val db: StateDatabase,
    private val syncPaths: List<String> = emptyList(),
    private val standingScope: List<String> = emptyList(),
    private val excludePatterns: List<String> = emptyList(),
    private val verifyIntegrity: Boolean = false,
    private val providerId: String = "",
    private val bandwidthLimits: BandwidthLimits = BandwidthLimits(),
    private val maxConcurrentTransfersOverride: Int? = null,
    private val maxConcurrentLargeDownloadsOverride: Int? = null,
    private val bulkReapGuard: Boolean = true,
    private val fastBootstrap: Boolean = false,
    private val mountIgnore: IgnoreSettings? = null,
    private val guardIgnore: UploadIgnoreCheck? = null,
    private val cacheRoot: Path? = null,
    private val cacheKey: String = providerId,
    private val localRoot: Path? = null,
    private val localFoldsCase: Boolean = NameKey.platformFoldsCase,
    val trashNamespace: TrashNamespace = TrashNamespace(),
    val viewNamespaces: ViewNamespaces = ViewNamespaces.NONE,
    val backupsNamespace: BackupsNamespace = BackupsNamespace(),
    val enumerationTracker: EnumerationTracker = EnumerationTracker(),
    private val viewInvalidationSink: (changedPaths: Set<String>, full: Boolean, moved: List<RemoteGather.RemoteMerge.Move>) -> Unit = { _, _, _ -> },
    private val uploadInFlight: (path: String) -> Boolean = { false },
    private val auditLog: AuditSink? = null,
    private val onTransferProgress: (path: String, transferred: Long, total: Long) -> Unit = { _, _, _ -> },
    private val onScanProgress: (count: Int) -> Unit = {},
    private val onWarning: (message: String) -> Unit = {},
    private val onSkippedOp: (label: String, path: String, reason: String, dryRun: Boolean) -> Unit = { _, _, _, _ -> },
    private val localTopAliases: (remoteChanges: Map<String, CloudItem>) -> Map<String, String> = { emptyMap() },
    private val localFolderExists: (remotePath: String) -> Boolean = { false },
    private val matchesGlob: (path: String, pattern: String) -> Boolean,
    private val acceptExcludePatterns: (patterns: List<String>) -> List<String>,
    val log: Logger = LoggerFactory.getLogger(EngineCoreHost::class.java),
) : MountHost,
    EnumerationEntryPoint {
    init {
        trashNamespace.refresh(db)
        backupsNamespace.refresh(db)
    }

    /** Mount upload ignore rules, or null when [mountIgnore] is off. */
    val uploadIgnore: UploadIgnore? =
        mountIgnore?.let { settings ->
            val ruleRows = RuleFileRows.of(db)
            UploadIgnore(
                CacheIgnoreSource(
                    HydrationCacheLayout.hydrationCacheRoot(cacheRoot ?: HydrationCacheLayout.defaultHydrationCacheRoot(), cacheKey),
                    rows = ruleRows,
                    inCloud = ruleRows::inCloud,
                    lost = ruleRows::lost,
                    kept = LocalRuleFiles.under(ignoreRuleFilesRoot(), db, settings.maxRuleFileBytes),
                    fetched =
                        CloudRuleFiles(
                            dir = ignoreRuleFilesRoot(),
                            lookup = ::cloudRuleFile,
                            download = { id, remotePath, destination -> provider.downloadById(id, remotePath, destination) },
                            transfers = { guard.ruleFileTransfers },
                            maxBytes = settings.maxRuleFileBytes,
                            contentMatches = { file, hash -> HashVerifier.verify(file, hash, provider.hashAlgorithm()) },
                        ),
                ),
                settings,
            )
        }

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

    private val effectiveExcludePatterns: List<String> =
        acceptExcludePatterns((org.krost.unidrive.sync.DefaultExcludePatterns.PATTERNS + excludePatterns).distinct())

    private val effectiveIgnore: UploadIgnoreCheck? = uploadIgnore ?: guardIgnore

    private val providerMetadata = org.krost.unidrive.ProviderRegistry.getMetadata(providerId)

    private val effectiveTransferBudget: Int = effectiveTransferBudget(maxConcurrentTransfersOverride, providerMetadata)

    /** Shared scope, excludes, and transfer budget for sync passes and mount operations. */
    val guard: RemoteOperationGuard =
        RemoteOperationGuard(
            standingScope = standingScope,
            syncPaths = syncPaths,
            // When ignore rules are active, they own the overridable built-in defaults.
            excludePatterns =
                if (effectiveIgnore == null) {
                    effectiveExcludePatterns
                } else {
                    effectiveExcludePatterns.filterNot { it in org.krost.unidrive.sync.DefaultExcludePatterns.PATTERNS }
                },
            maxConcurrentTransfers = effectiveTransferBudget,
            maxConcurrentSmallDownloads = providerMetadata?.maxConcurrentSmallDownloads ?: 4,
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

    val caseFolds: Boolean = NameKey.foldsCase(provider.caseSensitivity, localFoldsCase)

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

    /** Resolves a logical path inside the profile's hydration cache; throws [SecurityException] if it escapes. */
    fun resolveCachePath(path: String): Path =
        CachePaths.resolveInside(
            HydrationCacheLayout.hydrationCacheRoot(cacheRoot ?: HydrationCacheLayout.defaultHydrationCacheRoot(), cacheKey),
            path,
        )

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

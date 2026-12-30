package org.krost.unidrive.sync

import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.AuditSink
import org.krost.unidrive.engine.BackupsNamespace
import org.krost.unidrive.engine.EngineCoreHost
import org.krost.unidrive.engine.NameKey
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.model.PendingLocal
import org.slf4j.LoggerFactory
import java.nio.file.Path

// #265 E4: the host of a mount profile. What building a SyncEngine did for a mount beyond the core host happens here;
// a bare EngineCoreHost would lose it without an error.
@Suppress("LongParameterList")
fun mountCoreHost(
    provider: CloudProvider,
    db: StateDatabase,
    syncRoot: Path,
    providerId: String = "",
    cacheKey: String = providerId,
    cacheRoot: Path? = null,
    syncPaths: List<String> = emptyList(),
    standingScope: List<String> = emptyList(),
    excludePatterns: List<String> = emptyList(),
    mountIgnore: IgnoreSettings? = null,
    verifyIntegrity: Boolean = false,
    maxPendingAttempts: Int = PendingLocal.MAX_ATTEMPTS, // only named in the settings line: the mirror's planner acts on it
    bandwidthLimits: BandwidthLimits = BandwidthLimits(),
    maxConcurrentTransfersOverride: Int? = null,
    maxConcurrentLargeDownloadsOverride: Int? = null,
    bulkReapGuard: Boolean = true,
    trashNamespace: TrashNamespace = TrashNamespace(),
    viewNamespaces: ViewNamespaces = ViewNamespaces.NONE,
    backupsNamespace: BackupsNamespace = BackupsNamespace(),
    viewInvalidationSink: (changedPaths: Set<String>, full: Boolean, moved: List<RemoteGather.RemoteMerge.Move>) -> Unit = { _, _, _ -> },
    uploadInFlight: (path: String) -> Boolean = { false },
    auditLog: AuditSink? = null,
): EngineCoreHost {
    val log = LoggerFactory.getLogger("org.krost.unidrive.sync.SyncEngine") // the name these lines have always had
    log.info(engineSettingsLine(verifyIntegrity, maxPendingAttempts, maxConcurrentLargeDownloadsOverride, bandwidthLimits))
    val localRoot = LocalRootQuestions(syncRoot)
    return EngineCoreHost(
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
        mountIgnore = mountIgnore,
        cacheRoot = cacheRoot,
        cacheKey = cacheKey,
        localRoot = syncRoot,
        localFoldsCase = NameKey.localFoldsCase(syncRoot),
        trashNamespace = trashNamespace,
        viewNamespaces = viewNamespaces,
        backupsNamespace = backupsNamespace,
        viewInvalidationSink = viewInvalidationSink,
        uploadInFlight = uploadInFlight,
        auditLog = auditLog,
        localTopAliases = localRoot::canonicalToLocalTop,
        localFolderExists = localRoot::holdsFolder,
        matchesGlob = ExcludeGlob::matches,
        acceptExcludePatterns = ExcludePatterns::accepted,
        log = log,
    )
}

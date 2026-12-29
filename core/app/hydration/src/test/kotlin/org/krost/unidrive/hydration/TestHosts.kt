package org.krost.unidrive.hydration

import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.AuditSink
import org.krost.unidrive.engine.BackupsNamespace
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.RemoteGather.RemoteMerge
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.mountCoreHost
import java.nio.file.Path

// The host this suite runs on: the one a mount daemon builds (mountCoreHost, #265). A test that needs rows calls
// enumerateRemoteIntoState, as the daemon does. The parameters are the ones the suite passes.
@Suppress("LongParameterList")
internal fun testHost(
    provider: CloudProvider,
    db: StateDatabase,
    syncRoot: Path,
    cacheRoot: Path? = null,
    cacheKey: String = "",
    standingScope: List<String> = emptyList(),
    syncPaths: List<String> = emptyList(),
    excludePatterns: List<String> = emptyList(),
    viewInvalidationSink: (
        changedPaths: Set<String>,
        full: Boolean,
        moved: List<RemoteMerge.Move>,
    ) -> Unit = { _, _, _ -> },
    auditLog: AuditSink? = null,
    trashNamespace: TrashNamespace = TrashNamespace(),
    verifyIntegrity: Boolean = false,
    backupsNamespace: BackupsNamespace = BackupsNamespace(),
    mountIgnore: IgnoreSettings? = null,
    viewNamespaces: ViewNamespaces = ViewNamespaces.NONE,
): MountHost =
    mountCoreHost(
        provider = provider,
        db = db,
        syncRoot = syncRoot,
        cacheRoot = cacheRoot,
        cacheKey = cacheKey,
        standingScope = standingScope,
        syncPaths = syncPaths,
        excludePatterns = excludePatterns,
        viewInvalidationSink = viewInvalidationSink,
        auditLog = auditLog,
        trashNamespace = trashNamespace,
        verifyIntegrity = verifyIntegrity,
        backupsNamespace = backupsNamespace,
        mountIgnore = mountIgnore,
        viewNamespaces = viewNamespaces,
    )

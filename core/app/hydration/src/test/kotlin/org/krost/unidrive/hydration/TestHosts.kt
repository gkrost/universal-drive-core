package org.krost.unidrive.hydration

import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.BackupsNamespace
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.RemoteGather.RemoteMerge
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.audit.AuditLog
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.mountCoreHost
import java.nio.file.Path

// #265 E3: the only construction site of this suite's host (TestHostsGuardTest keeps it that way).
//
// testHost is for a test that exercises the mount only. It answers a MountHost, so the compiler refuses a
// SyncEngine member in such a test. It builds the host a mount daemon runs on (mountCoreHost, #265 E4), or, with the
// property unidrive.test.host=engine, a SyncEngine. The build runs the suite on both (hydration/build.gradle.kts).
//
// No test drives mirror behaviour through the mount any more (#265 E6): a test that needs rows calls
// enumerateRemoteIntoState, as the daemon does. E7 deletes the engine host.
//
// The parameters are the ones the suite passes, and an omitted argument keeps SyncEngine's default. cacheKey
// defaults to "" because no test passes providerId, and SyncEngine's own default for cacheKey is that providerId.
// SyncEngine's reporter and conflictPolicy are not parameters: EngineCoreHost has neither, and no test needs a
// value other than the default.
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
    auditLog: AuditLog? = null,
    trashNamespace: TrashNamespace = TrashNamespace(),
    verifyIntegrity: Boolean = false,
    backupsNamespace: BackupsNamespace = BackupsNamespace(),
    mountIgnore: IgnoreSettings? = null,
    viewNamespaces: ViewNamespaces = ViewNamespaces.NONE,
): MountHost =
    if (System.getProperty("unidrive.test.host") == "engine") {
        testSyncEngine(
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
    } else {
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
    }

@Suppress("LongParameterList")
private fun testSyncEngine(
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
    auditLog: AuditLog? = null,
    trashNamespace: TrashNamespace = TrashNamespace(),
    verifyIntegrity: Boolean = false,
    backupsNamespace: BackupsNamespace = BackupsNamespace(),
    mountIgnore: IgnoreSettings? = null,
    viewNamespaces: ViewNamespaces = ViewNamespaces.NONE,
): SyncEngine =
    SyncEngine(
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

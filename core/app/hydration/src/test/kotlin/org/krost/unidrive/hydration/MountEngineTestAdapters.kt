package org.krost.unidrive.hydration

import org.krost.unidrive.engine.AuditSink
import org.krost.unidrive.engine.EngineCoreHost
import org.krost.unidrive.engine.EnumerationEntryPoint
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.ignore.UploadIgnore
import java.nio.file.Path

// These test-only adapters forward to the host's one mount front-end (MountEngine.over), the same instance its
// HydrationImpl uses.

internal val MountHost.mount: MountEngine get() = MountEngine.over(this)

internal suspend fun MountHost.ensureHydrated(path: String): Path = mount.ensureHydrated(path)

internal suspend fun MountHost.uploadFromCache(
    path: String,
    cachePath: Path,
    ifMatchETag: String? = null,
    onProgress: ((Long, Long) -> Unit)? = null,
) = mount.uploadFromCache(path, cachePath, ifMatchETag, onProgress)

internal suspend fun MountHost.createRemoteFolder(path: String) = mount.createRemoteFolder(path)

internal suspend fun MountHost.deleteRemote(path: String) = mount.deleteRemote(path)

internal suspend fun MountHost.renameRemote(
    oldPath: String,
    newPath: String,
) = mount.renameRemote(oldPath, newPath)

internal suspend fun MountHost.remoteItemOrNull(path: String) = mount.remoteItemOrNull(path)

internal fun MountHost.resolveCachePath(path: String): Path = mount.resolveCachePath(path)

// The refresh the daemon's verbs run (sync.enumerate, the poller).
internal suspend fun MountHost.enumerateRemoteIntoState(reset: Boolean): EnumerateResult =
    (this as EnumerationEntryPoint).enumerateRemoteIntoState(reset)

internal val MountHost.uploadIgnore: UploadIgnore? get() = (this as EngineCoreHost).uploadIgnore

/** The mutations a host reported, one `<action> <path> <result>` each. */
internal class RecordingAudit : AuditSink {
    val lines = java.util.concurrent.CopyOnWriteArrayList<String>()

    override fun emit(
        action: String,
        path: String,
        result: String,
        size: Long?,
        oldHash: String?,
        newHash: String?,
    ) {
        lines += "$action $path $result"
    }
}

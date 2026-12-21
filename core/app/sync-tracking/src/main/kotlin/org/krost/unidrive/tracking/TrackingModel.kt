package org.krost.unidrive.tracking

import org.krost.unidrive.CloudItem
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteConflictException
import java.time.Instant

/**
 * Per-path sync state. A path is `Untracked` until the client has crossed the sync boundary for it
 * (downloaded or uploaded) at least once; untracked paths are invisible to deletion logic.
 */
enum class TrackState {
    /** Exists locally and/or remotely; never touched by the client. */
    Untracked,

    TrackedSynced,

    TrackedLocalMod,

    TrackedRemoteMod,

    TrackedBothMod,

    TrackedLocalGone,

    TrackedRemoteGone,

    TrackedBothGone,

    // Pending*: crash-recoverable in-flight states; a row may carry partial state of the side it never finished.
    PendingUpload,

    PendingDownload,

    PendingDeleteLocal,

    PendingDeleteRemote,
}

/**
 * What the client knows about a path; the durable identity is `(providerId, remoteFileId)` once known.
 * `remoteFileId` may be null on a `PendingDownload`/`PendingUpload` row created before the first round-trip.
 * A non-null id means a completed transfer or observation established the remote side, which is what lets a
 * hashless provider's row (no etag) read as remote-gone; the one edge is `claim()`, which copies the id from
 * `observeRemote` even for a tombstoned item. The hash/size/etag fields are the last successful sync's snapshot.
 */
data class TrackingRecord(
    val path: String,
    val providerId: String,
    val remoteFileId: String?,
    val state: TrackState,
    val localHash: String?,
    val localSize: Long?,
    val remoteEtag: String?,
    val remoteSize: Long?,
    val lastSynced: Instant,
    /** The mtime of the bytes [localHash] was taken of: a scan reuses the hash while size and mtime hold. */
    val localMtime: Instant? = null,
    /** The provider's write token of the version [remoteEtag] describes (OneDrive: the Graph eTag); null if none or the row predates it. */
    val remoteVersion: String? = null,
) {
    /**
     * The `ifMatchETag` for a replace or delete of this row's item. A provider with its own write tokens
     * ([providerReportsVersions]; OneDrive) takes only the scan-time [remoteVersion], never the content hash,
     * so a version saved in the cloud after the scan is refused; a row without one sends nothing. Any other
     * provider gets [remoteEtag]. Same rule as `SyncEntry.ifMatchFor`.
     */
    fun writeGuard(providerReportsVersions: Boolean): String? = if (providerReportsVersions) remoteVersion else remoteEtag

    // Same item and same bytes (a metadata change moves OneDrive's eTag, not its hash): take the scan-time
    // version so the planned replace is not refused for an older one.
    internal fun withScanVersion(remote: RemoteObservation): TrackingRecord {
        val seen = remote.version ?: return this
        val sameItem = remote.exists && remote.remoteFileId == remoteFileId
        val sameBytes = remoteEtag != null && remote.etag == remoteEtag
        return if (sameItem && sameBytes && seen != remoteVersion) copy(remoteVersion = seen) else this
    }
}

/**
 * A provider refused a conditional write because its token is stale: the typed conflict, or the provider's own HTTP 412
 * (OneDrive's delete, and its replace of a shared item). The SPI allows either (see `CloudProviderConformanceTest`).
 */
internal fun ProviderException.isStaleTokenRefusal(): Boolean = this is RemoteConflictException || httpStatus == 412

/**
 * Live observation of a local path; `exists = false` means absent. `inode` (POSIX `fileKey()`, NTFS file id) may
 * be null where the JDK cannot provide one.
 */
data class LocalObservation(
    val exists: Boolean,
    val hash: String?,
    val size: Long?,
    val mtime: Instant?,
    val inode: String?,
)

/** Live observation of a remote path; `etag` is the server's opaque change marker. */
data class RemoteObservation(
    val exists: Boolean,
    val remoteFileId: String?,
    val etag: String?,
    val size: Long?,
    val hash: String?,
    val serverMtime: Instant?,
    /** The item's write token ([CloudItem.version]), recorded as [TrackingRecord.remoteVersion]. */
    val version: String? = null,
)

/** The observation of this item; [exists] false for a tombstone. The content hash is the change marker (`etag`). */
internal fun CloudItem.observed(exists: Boolean = !deleted): RemoteObservation =
    RemoteObservation(exists, id, etag = hash, size = size, hash = hash, serverMtime = modified, version = version)

/**
 * Opt-in adoption for hashless remote providers (Internxt). With both hashes absent, content identity is
 * unprovable, so the default [OFF] reports a collision instead of adopting.
 * [SIZE] adopts when both hashes are null and sizes are equal; [NAME] adopts when both hashes are null and the
 * path exists on both sides (weakest; for a bulk first scan).
 */
enum class AutoMatchMode { OFF, SIZE, NAME }

/** The reconciler's pure decision for one path; the engine's apply loop matches it exhaustively. */
sealed class ReconcileAction {
    abstract val path: String

    data class NoOp(override val path: String) : ReconcileAction()

    data class DownloadRemote(override val path: String) : ReconcileAction()

    data class UploadLocal(override val path: String) : ReconcileAction()

    // Both delete propagations are subject to the batch guard.
    data class PropagateLocalDelete(override val path: String) : ReconcileAction()

    data class PropagateRemoteDelete(override val path: String) : ReconcileAction()

    /** Both sides diverged: no silent winner; the user picks one with `unidrive ts claim <path>`. */
    data class ReportCollision(override val path: String, val reason: String) : ReconcileAction()

    /**
     * A collision [TsConflictPolicy.KEEP_BOTH] resolves automatically. The reconciler only decides (the
     * conflict-copy name needs IO); the engine uploads the local bytes under a conflict-copy path next to [path]
     * and syncs [path] to the remote it kept. The canonical row must record that remote, never the copy's
     * id/hash/etag, or the next pass would read it as remotely changed and download over the local bytes.
     */
    data class ResolveKeepBoth(override val path: String, val reason: String) : ReconcileAction()
}

/**
 * Conflict policy of this engine, kept separate from the legacy `ConflictPolicy`, whose LOCAL_WINS/REMOTE_WINS
 * this engine does not automate (`ts claim` is local-wins by hand, `ts unclaim` + `ts sync` remote-wins).
 */
sealed interface TsConflictPolicy {
    /** Report every collision and act on none; the user resolves with `ts claim` / `ts unclaim`. */
    data object REPORT : TsConflictPolicy

    /**
     * Keep both: at an untracked create-collision the local bytes upload under a conflict-copy path while the
     * canonical path adopts the remote; at a tracked both-changed collision the local edit survives as the copy.
     * Delete-meets-edit stays a reported collision: a resolution never resurrects a deleted path.
     */
    data object KEEP_BOTH : TsConflictPolicy
}

/** How many `(conflict copy n)` names [conflictCopyPath] tries before it refuses. */
internal const val KEEP_BOTH_MAX_NAME_ATTEMPTS: Int = 1000

/**
 * `dir/stem (conflict copy).ext`, then `(conflict copy 2)`, … while [isTaken]. The extension comes from the file
 * name only, and the stem is cut on a code-point boundary to keep the name within the 255-UTF-16-unit component
 * limit. Throws [IllegalStateException] once [KEEP_BOTH_MAX_NAME_ATTEMPTS] are spent.
 */
internal inline fun conflictCopyPath(
    path: String,
    isTaken: (String) -> Boolean,
): String {
    val cut = path.lastIndexOf('/')
    val dir = if (cut >= 0) path.substring(0, cut + 1) else ""
    val leaf = path.substring(cut + 1)
    val ext = leaf.substringAfterLast('.', "")
    val stem = if (ext.isNotEmpty()) leaf.substringBeforeLast('.') else leaf
    val dotExt = if (ext.isNotEmpty()) ".$ext" else ""
    for (n in 1..KEEP_BOTH_MAX_NAME_ATTEMPTS) {
        val counter = if (n == 1) "" else " $n"
        val tail = " (conflict copy)$counter$dotExt"
        val candidate = "$dir${org.krost.unidrive.io.NameLimit.fitStem(stem, tail.length)}$tail"
        if (!isTaken(candidate)) return candidate
    }
    error("no free conflict-copy name for $path after $KEEP_BOTH_MAX_NAME_ATTEMPTS attempts")
}

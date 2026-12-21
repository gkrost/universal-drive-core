package org.krost.unidrive.tracking

import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory

/**
 * Marks tracked paths remote-absent for an incremental delta (folder tombstone, id-only tombstone, move);
 * a delta lists none of the affected old paths, so they would otherwise read as unchanged-present.
 */
internal class DeltaAbsence(
    private val trackingSet: TrackingSet,
    private val providerId: String,
) {
    private val log = LoggerFactory.getLogger(DeltaAbsence::class.java)

    // A provider may report a deleted folder as a plain deleted item, so any tombstone whose id does not
    // resolve to exactly one tracked file counts as a folder.
    fun coversSubtree(
        item: CloudItem,
        idPaths: List<String>,
    ): Boolean = item.deleted && idPaths.size != 1 && isUsableFilePath(item.path)

    // The reconciler and apply step still decide per file: a locally edited file is preserved.
    fun markSubtreeAbsent(
        folderPath: String,
        out: MutableMap<String, RemoteObservation>,
        trackedPaths: Lazy<Iterable<String>>,
    ) {
        val prefix = "$folderPath/"
        for (tracked in trackedPaths.value) {
            if (!tracked.startsWith(prefix) || out[tracked]?.exists == true) continue
            if (trackingSet.lookup(tracked)?.providerId != providerId) continue
            out[tracked] = RemoteObservation(false, null, null, null, null, null)
        }
    }

    // A tombstone's path is often absent or a synthetic parent path, so the id is resolved to tracking rows
    // first; one id may be held by several rows (a move whose old path was kept).
    fun markTombstoned(
        item: CloudItem,
        idPaths: List<String>,
        out: MutableMap<String, RemoteObservation>,
    ) {
        val targetPaths = idPaths.ifEmpty { listOfNotNull(item.path.takeIf { tombstonePathIsTracked(item, it) }) }
        if (targetPaths.isEmpty()) {
            log.warn("Ignoring pathless remote tombstone with untracked id {}", item.id)
            return
        }
        for (targetPath in targetPaths) {
            val priorAtPath = out[targetPath]
            if (priorAtPath?.exists == true && priorAtPath.remoteFileId != item.id) {
                // A stale tombstone must not mask a newer object occupying the same path.
                log.warn("Ignoring stale tombstone id={} for live path {}", item.id, LogPath.of(targetPath))
                log.debug("Ignoring stale tombstone id={} for live path {}", item.id, targetPath)
                continue
            }
            out[targetPath] = RemoteObservation(false, item.id, null, null, null, null)
        }
    }

    // An id is live at one path only. A move arrives as the same id under a new path and says nothing about
    // the old ones, so every other tracked path holding the id is remote-absent; a not-yet-tracked earlier
    // path seen in this walk is dropped, since un-observing it would read as unchanged-present.
    fun markMovedAbsent(
        item: CloudItem,
        out: MutableMap<String, RemoteObservation>,
        livePathById: MutableMap<String, String>,
    ) {
        val earlier = livePathById.put(item.id, item.path)
        val newPathKnown = trackingSet.lookup(item.path)?.remoteFileId == item.id
        if (earlier != null && earlier != item.path && !newPathKnown) {
            if (out[earlier]?.remoteFileId == item.id) out.remove(earlier)
        }
        for (oldPath in trackingSet.pathsByRemoteId(providerId, item.id)) {
            if (oldPath != item.path && out[oldPath]?.exists != true) {
                out[oldPath] = RemoteObservation(false, item.id, null, null, null, null)
            }
        }
    }

    private fun tombstonePathIsTracked(
        item: CloudItem,
        candidate: String,
    ): Boolean {
        if (!isUsableFilePath(candidate)) return false
        val row = trackingSet.lookup(candidate) ?: return true
        return row.providerId == providerId && (row.remoteFileId == null || row.remoteFileId == item.id)
    }

    private fun isUsableFilePath(path: String): Boolean =
        path.isNotBlank() && path != "/" && !path.endsWith('/') && !path.split('/').any { it == ".." }
}

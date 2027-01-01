package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.FolderNotEmptyException
import org.krost.unidrive.engine.RemoteErrors
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.EntryStatus
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger
import java.time.Instant

// Every not_empty answer logs why; the wire token stays not_empty, the reason, child and changed_fields ride along.
internal fun refusedNotEmpty(
    log: Logger,
    path: String,
    recursive: Boolean,
    reason: String,
    child: String? = null,
    changedFields: List<String> = emptyList(),
    diffDetail: String? = null,
): RmdirResult {
    if (child == null) {
        LogPath.info(log, "rmdir of {} refused: not_empty reason={} recursive={}", LogPath.hashed(path), reason, recursive)
    } else if (changedFields.isNotEmpty()) {
        val detail = diffDetail?.let { " $it" }.orEmpty()
        LogPath.info(
            log,
            "rmdir of {} refused: not_empty reason={} recursive={} child={} changed_fields={}{}",
            LogPath.hashed(path),
            reason,
            recursive,
            LogPath.hashed(child),
            changedFields,
            detail,
        )
    } else {
        LogPath.info(log, "rmdir of {} refused: not_empty reason={} recursive={} child={}", LogPath.hashed(path), reason, recursive, LogPath.hashed(child))
    }
    return RmdirResult.NotEmpty(reason, child, changedFields)
}

// Returns the field names where a live child differs from the row the mount observed (empty when unchanged): no row,
// file and folder swapped, or a file whose size, time or identity moved; folder metadata never counts. Fields omitted
// from a listing (e.g. S3's ETag carries no proven content hash) are skipped rather than read as a move. A version/eTag
// change alone is not a change when size, modified (if present) and hash or content id prove the bytes equal.
internal fun differsFromObserved(
    child: CloudItem,
    row: SyncEntry?,
): List<String> {
    if (row == null) return listOf("unobserved")
    if (row.isFolder != child.isFolder) return listOf("kind")
    if (child.isFolder) return emptyList()
    val changed = mutableListOf<String>()
    if (child.size != row.remoteSize) changed += "size"
    if (row.remoteModified != null && child.modified != null && child.modified != row.remoteModified) changed += "modified"
    if (row.remoteHash != null && child.hash != null && child.hash != row.remoteHash) changed += "hash"
    if (row.remoteContentId != null && child.contentId != null && child.contentId != row.remoteContentId) changed += "content_id"
    if (row.remoteVersion != null && child.version != null && child.version != row.remoteVersion) changed += "version"
    val contentProvenEqual =
        (row.remoteHash != null && child.hash != null && child.hash == row.remoteHash) ||
            (row.remoteContentId != null && child.contentId != null && child.contentId == row.remoteContentId)
    if (changed.size == 1 && changed[0] == "version" && contentProvenEqual) return emptyList()
    return changed
}

private fun valueShape(value: String?): String = if (value == null) "null" else "present:len=${value.length}"

private fun describeChangedFields(
    child: CloudItem,
    row: SyncEntry?,
    changedFields: List<String>,
): String? {
    if (row == null || changedFields.isEmpty()) return null
    return changedFields.joinToString(" ") { field ->
        when (field) {
            "kind" -> "kind(row=${if (row.isFolder) "folder" else "file"},live=${if (child.isFolder) "folder" else "file"})"
            "size" -> "size(row=${row.remoteSize},live=${child.size})"
            "modified" -> "modified(row=${row.remoteModified},live=${child.modified})"
            "hash" -> "hash(row=${valueShape(row.remoteHash)},live=${valueShape(child.hash)})"
            "content_id" -> "content_id(row=${valueShape(row.remoteContentId)},live=${valueShape(child.contentId)})"
            "version" -> "version(row=${valueShape(row.remoteVersion)},live=${valueShape(child.version)})"
            else -> field
        }
    }
}

internal fun unobservedChild(
    child: CloudItem,
    row: SyncEntry?,
    changedFields: List<String> = emptyList(),
) = UnobservedChildException(
    reason = if (row == null) UnobservedChildException.UNOBSERVED else UnobservedChildException.CHANGED,
    childPath = child.path,
    changedFields = if (row == null) emptyList() else changedFields,
    diffDetail = if (row == null) null else describeChangedFields(child, row, changedFields),
)

// The refusal of a listed [child] the rows do not account for. A child with no row under any status would refuse for
// ever (no delta delivers it again), so it gets its row here and the delete still refuses until the client has listed
// the folder. Only where a whole listing of the folder is on record: otherwise the next delete would take it unseen.
internal fun refusedChild(
    child: CloudItem,
    row: SyncEntry?,
    changedFields: List<String>,
    siblings: List<CloudItem>,
    folderPath: String,
    db: StateDatabase,
    folders: LiveFolderList,
    log: Logger,
): UnobservedChildException {
    val rowless = row == null && db.recovery.getEntryByRemoteIdAnyStatus(child.id) == null
    val windowArmed = folders.lastWholeListing(PathNormalizer.nfc(folderPath)) != null
    if (rowless && windowArmed && folders.indexUnobserved(child, siblings)) {
        val line = "#1385: {} is live in the cloud and held no row; it has one now, and a fresh whole listing of {} lets the folder delete through"
        log.info(line, LogPath.of(child.path), LogPath.of(folderPath))
        log.debug(line, child.path, folderPath)
    }
    return unobservedChild(child, row, changedFields)
}

// A row a delta indexed after [listedAt], when a client was last told the folder whole, is a child the client's
// comparison cannot have seen: refused as UNOBSERVED. Files only, and only files that never had a local copy
// ([SyncEntry.localMtime]; the client knows those). Null [listedAt]: nothing to compare, the delete's own listings
// guard. A tie of a coarse clock refuses; of several rows the first indexed is named.
internal fun refuseIndexedAfterWholeListing(
    rowsBelow: List<SyncEntry>,
    listedAt: Instant?,
) {
    if (listedAt == null) return
    rowsBelow
        .filter { !it.isFolder && !it.isHydrated && it.localMtime == null && !it.lastSynced.isBefore(listedAt) }
        .minWithOrNull(compareBy<SyncEntry>({ it.lastSynced }, { it.path }))
        ?.let { throw UnobservedChildException(UnobservedChildException.UNOBSERVED, it.path) }
}

// Names how to clear it: only a fresh whole listing of this folder, never one of its parent, re-arms the window.
internal fun refuseIndexedAfterWholeListing(
    rowsBelow: List<SyncEntry>,
    listedAt: Instant?,
    folderPath: String,
    log: Logger,
) {
    try {
        refuseIndexedAfterWholeListing(rowsBelow, listedAt)
    } catch (e: UnobservedChildException) {
        LogPath.info(log,
            "#853: {} was indexed after the folder's last whole listing; a fresh whole listing of {} itself is what lets the same rmdir through, a listing of the child's parent does not",
            LogPath.hashed(e.childPath),
            LogPath.hashed(folderPath),
        )
        throw e
    }
}

// A listed child without an alive row passes when the mount recently deleted its id, or the rows hold the id as a
// DELETED tombstone (an enumeration reap leaves no receipt, and a provider listing can lag for days). Only that second
// case is confirmed once by [probeAbsent]. remote_id is the primary key: a TRASHED row refuses, an alive one is
// compared (a restore).
internal suspend fun listedChildPassesOver(
    child: CloudItem,
    observedAliveRow: SyncEntry?,
    ownDeletes: Set<String>,
    db: StateDatabase,
    probeAbsent: suspend (CloudItem) -> Boolean,
): Boolean {
    if (observedAliveRow != null) return false
    if (db.getEntryByRemoteId(child.id) != null) return false
    if (child.id in ownDeletes) return true
    if (db.recovery.getEntryByRemoteIdAnyStatus(child.id)?.status != EntryStatus.DELETED) return false
    return probeAbsent(child)
}

// True only for not-found, or an item marked deleted or trashed; an outage is no proof of absence.
@Suppress("TooGenericExceptionCaught") // only a not-found answer proves the item gone; every other failure refuses
internal suspend fun listedGhostIsGone(
    provider: CloudProvider,
    child: CloudItem,
    log: Logger,
): Boolean =
    try {
        val item = provider.getMetadata(child.path)
        val gone = item.deleted || item.trashed
        if (!gone) LogPath.info(log, "#853: {} is held DELETED, but the cloud answers it live; the folder delete refuses", LogPath.hashed(child.path))
        gone
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        if (RemoteErrors.isNotFound(e)) {
            true
        } else {
            LogPath.info(log, "#853: {} is held DELETED, but its probe failed ({}: {}); the folder delete refuses", LogPath.hashed(child.path), e.javaClass.simpleName, LogPath.atDebug(e.message))
            false
        }
    }

/**
 * The snapshot guard's refusal: [reason] is [UNOBSERVED], [CHANGED] or [REPEATED_LISTING], [childPath] the listed item.
 */
class UnobservedChildException(
    val reason: String,
    val childPath: String,
    val changedFields: List<String> = emptyList(),
    val diffDetail: String? = null,
) : FolderNotEmptyException("Remote folder contains an unobserved or changed child") {
    companion object {
        const val UNOBSERVED = "remote_unobserved"
        const val CHANGED = "remote_changed"
        const val REPEATED_LISTING = "remote_listing_repeats"
    }
}

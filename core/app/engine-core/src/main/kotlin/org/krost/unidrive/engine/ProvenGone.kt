package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry

/** UD-360: the ids of those [rows] the last gather proved gone: a tombstone of the item or of a folder it was in, or a [complete] gather that did not name it in any way, by the absence sweep's own exceptions. */
fun RemoteGather.provenGone(
    db: StateDatabase,
    rows: Collection<SyncEntry>,
    delivered: Map<String, CloudItem>,
    complete: Boolean,
): Set<String> {
    val listing = outsideRoot.lastListing ?: return emptySet()
    val alive = delivered.values.filterNot { it.deleted }.mapTo(HashSet()) { it.id }

    fun isTombstoned(row: SyncEntry) = row.remoteId !in alive && (row.remoteId in listing.deletedIds || (row.remotePath ?: row.path) in listing.deletedPaths)
    val folders = HashMap<String, Boolean>()

    fun isInTombstonedFolder(path: String): Boolean {
        val folder = path.substringBeforeLast('/', "")
        if (folder.isEmpty()) return false
        return folders.getOrPut(folder) {
            val row = db.getEntry(folder)
            row?.remoteId !in alive && (row?.let(::isTombstoned) == true || isInTombstonedFolder(folder))
        }
    }
    return rows.filter { row -> isTombstoned(row) || (mayBeGone(row, alive, listing) && (complete || isInTombstonedFolder(row.path))) }.mapNotNullTo(HashSet()) { it.remoteId }
}

private fun RemoteGather.mayBeGone(
    row: SyncEntry,
    alive: Set<String>,
    listing: GatheredUnreachable,
): Boolean {
    val id = row.remoteId ?: return false
    val isThere = id in alive || id in listing.held || id in listing.twins || id in refusedPathIds
    val isJustSent = recentlyUploaded[row.remotePath ?: row.path]?.isAfter(listing.startedAt.minus(RemoteGather.RECENT_UPLOAD_REAP_GRACE)) == true
    return !isThere && !isJustSent && row.lastSynced.isBefore(listing.startedAt)
}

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

/** #1794: the ids of those [rows] whose own delete is not in [delivered], because a live item has the path; [expandReplacedFolders] adds the deletes of what was in such a folder. */
fun RemoteGather.deletedUnderTakenPath(
    rows: Collection<SyncEntry>,
    delivered: Map<String, CloudItem>,
): Set<String> {
    val listing = outsideRoot.lastListing ?: return emptySet()
    val taken = rows.filter { row -> delivered[row.remotePath ?: row.path].let { it != null && !it.deleted && it.id != row.remoteId } }
    if (taken.isEmpty()) return emptySet()
    val alive = delivered.values.asSequence().filterNot { it.deleted }.mapTo(HashSet()) { it.id }
    return taken.filter { it.remoteId !in alive && (it.remoteId in listing.deletedIds || (it.remotePath ?: it.path) in listing.deletedPaths) }.mapNotNullTo(HashSet()) { it.remoteId }
}

fun RemoteGather.expandReplacedFolders(
    db: StateDatabase,
    changes: MutableMap<String, CloudItem>,
) {
    val listing = outsideRoot.lastListing ?: return
    val told = db.getEntriesByRemoteIds(listing.deletedIds).values + db.getEntriesByPaths(listing.deletedPaths).values
    val lost = deletedUnderTakenPath(told.filter { it.isFolder }, changes)
    if (lost.isNotEmpty()) addTombstonesBelow(db, changes, told.filter { it.remoteId in lost }, there = listing.held)
}

internal fun addTombstonesBelow(
    db: StateDatabase,
    changes: MutableMap<String, CloudItem>,
    folders: List<SyncEntry>,
    there: Collection<String> = emptySet(),
) {
    if (folders.isEmpty()) return
    val deliveredAlive = changes.values.asSequence().filterNot { it.deleted }.mapTo(HashSet()) { it.id }
    for (folder in folders) {
        val rows = db.getEntriesByPrefix(folder.path.trimEnd('/') + "/")
        val movedOut = rows.filter { it.isFolder && it.remoteId in deliveredAlive }.map { it.path + "/" }
        for (row in rows) {
            val id = row.remoteId?.takeIf { movedOut.none(row.path::startsWith) } ?: continue
            val rowKey = DuplicateNames.keyOf(row.path, row.remotePath) ?: (row.remotePath ?: row.path)
            if (id in deliveredAlive || id in there || rowKey in changes) continue
            changes[rowKey] =
                CloudItem(
                    id = id,
                    name = rowKey.substringAfterLast('/'),
                    path = rowKey,
                    size = 0,
                    isFolder = row.isFolder,
                    modified = null,
                    created = null,
                    hash = null,
                    mimeType = null,
                    deleted = true,
                )
        }
    }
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

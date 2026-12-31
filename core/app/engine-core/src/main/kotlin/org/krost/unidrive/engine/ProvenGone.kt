package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry

/**
 * UD-360: the ids of those [rows] the last gather proved gone: a tombstone of the item or of the folder it was in, or a
 * [complete] gather that did not name it in any way, by the absence sweep's own exceptions. A folder with something in it
 * that is not proven gone is not gone either.
 */
fun RemoteGather.provenGone(
    db: StateDatabase,
    rows: Collection<SyncEntry>,
    delivered: Map<String, CloudItem>,
    complete: Boolean,
): Set<String> {
    val listing = outsideRoot.lastListing ?: return emptySet()
    return GoneProof(this, db, listing, delivered, complete).of(rows)
}

private class GoneProof(
    private val gather: RemoteGather,
    private val db: StateDatabase,
    private val listing: GatheredUnreachable,
    private val delivered: Map<String, CloudItem>,
    private val complete: Boolean,
) {
    private val alive = delivered.entries.filterNot { it.value.deleted }.associate { (path, item) -> item.id to path }
    private val isFullListing = gather.cursorState.lastGatherFull.strict == true
    private val namedAbove = HashMap<String, SyncEntry?>()

    fun of(rows: Collection<SyncEntry>): Set<String> {
        val (gone, there) = rows.partition(::isGone)
        val holding = HashSet<String>()
        for (row in there) if (row.remoteId !in alive) {
            var folder = parentOf(row.path)
            while (folder.isNotEmpty() && db.getEntry(folder)?.remoteId !in alive && holding.add(folder)) folder = parentOf(folder)
        }
        return gone.filterNot { it.path in holding }.mapNotNullTo(HashSet()) { it.remoteId }
    }

    private fun isGone(row: SyncEntry): Boolean {
        if (isThere(row)) return false
        if (isTombstoned(row)) return true
        if (isJustWritten(row)) return false
        val folder = namedFolderAbove(row.path)
        return (folder != null && isTombstoned(folder)) || (complete && (isFullListing || folder == null || !isCarried(row, folder)))
    }

    private fun isThere(row: SyncEntry): Boolean = row.remoteId.let { it == null || it in alive || it in listing.held || it in listing.twins || it in gather.refusedPathIds }

    private fun isTombstoned(row: SyncEntry): Boolean = !isThere(row) && (row.remoteId in listing.deletedIds || (row.remotePath ?: row.path) in listing.deletedPaths)

    private fun isJustWritten(row: SyncEntry): Boolean =
        !row.lastSynced.isBefore(listing.startedAt) ||
            gather.recentlyUploaded[row.remotePath ?: row.path]?.isAfter(listing.startedAt.minus(RemoteGather.RECENT_UPLOAD_REAP_GRACE)) == true

    /** The nearest folder above [path] that the listing says anything about. */
    private fun namedFolderAbove(path: String): SyncEntry? {
        val folder = parentOf(path)
        if (folder.isEmpty()) return null
        if (folder !in namedAbove) namedAbove[folder] = db.getEntry(folder)?.takeIf { it.remoteId != null && (isThere(it) || isTombstoned(it)) } ?: namedFolderAbove(folder)
        return namedAbove[folder]
    }

    // A delta names what changed: what is in a folder that is there went along with it, unless another item has its place there.
    private fun isCarried(
        row: SyncEntry,
        folder: SyncEntry,
    ): Boolean {
        val to = alive[folder.remoteId] ?: return true
        var path = to + row.path.removePrefix(folder.path)
        while (path.length > to.length) {
            if (delivered[path]?.deleted == false) return false
            path = parentOf(path)
        }
        return true
    }

    private fun parentOf(path: String): String = path.substringBeforeLast('/', "")
}

package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.PlacedNamespace
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path

/** #1751: the merge moves a renamed item's row and marks it with the old path. The next pass moves the file before it scans, or it would undo the rename in the cloud. */
internal class PlannedMoves(
    private val db: StateDatabase,
    private val syncRoot: Path,
) {
    /** This pass found the sync root empty, maybe a disk that is not mounted: what it finds or writes there settles no planned move. */
    @Volatile var held = false

    fun keeps(path: String): Boolean = held && db.pendingLocalMarkAt(path)?.let(PendingLocal::isPlanned) == true

    fun landed(path: String) {
        if (!keeps(path)) db.clearPendingLocal(path)
    }

    fun record(
        moving: Map<String, CloudItem>,
        delivered: Map<String, CloudItem>,
        merge: () -> Unit,
    ) {
        val before = db.getEntriesByRemoteIds(moving.values.map { it.id })
        val marked = db.pendingLocalMarks()
        val marks = marked.associate { (row, mark) -> row.remoteId to mark }
        val places = marked.mapNotNull { (row, mark) -> PendingLocal.placeOf(mark)?.let { row.path to it } }.toMap()
        val overtaken = marked.filter { (row, _) -> row.isFolder }.mapNotNull { (row, mark) -> PendingLocal.placeOf(mark)?.takeIf { place -> moving[place]?.let { !it.deleted && it.id != row.remoteId } == true }?.let { row to it } }
        val left =
            undeliveredBelow(before.values.filter { it.isFolder }, moving.values.associateBy { it.id }, delivered) { it.path in places } +
                overtaken.flatMap { (_, place) -> db.getEntriesByPrefix("$place/").filter { row -> row.remoteId != null && delivered.values.none { it.id == row.remoteId } } }
        merge()
        if (before.isEmpty() && overtaken.isEmpty()) return
        val moved = db.getEntriesByRemoteIds(before.keys).filter { (id, row) -> row.path != before.getValue(id).path && !PlacedNamespace.isRootId(id) }
        val folders =
            overtaken.mapNotNull { (row, place) -> db.getEntryByRemoteId(checkNotNull(row.remoteId))?.let { place to it.path } }.toMap() +
                moved.filterValues { it.isFolder }.entries.associate { (id, row) -> before.getValue(id).path to row.path }
        for (row in left) {
            val folder = ancestors(row.path).firstOrNull { it in folders } ?: continue
            val path = folders.getValue(folder) + row.path.removePrefix(folder)
            db.upsertEntry(row.copy(path = path), keepMarks = true)
            marks[row.remoteId]?.let { db.setPendingLocal(path, it) }
        }
        val items = moving.values.associateBy { it.id }
        for ((id, row) in moved) {
            val old = before.getValue(id)
            // #1796: the bytes are the old ones, also when the plan fetches nothing because the item at the new name read the same.
            if (row.isHydrated && Reconciler.renamedContentChanged(items.getValue(id), old)) db.upsertEntry(row.copy(isHydrated = false), keepMarks = true)
            marks[id]?.takeIf { PendingLocal.placeOf(it) == null }?.let { db.setPendingLocal(row.path, it) }
            if (old.path !in places && movesWithAFolder(old.path, row.path, folders)) continue
            val mark = marks[id]
            val from = placeOf(old.path, places)
            val keep = held && mark?.let(PendingLocal::isPlanned) == true
            if (from != row.path && (keep || isPresent(from))) db.setPendingLocal(row.path, PendingLocal.planned(from))
        }
    }

    // Only the merge can tell the rows of a folder that is renamed without them from those of a new item that takes its name. A row
    // without its bytes follows the folder in any case: [LocalMoves] could not tell it later.
    private fun undeliveredBelow(
        folders: List<SyncEntry>,
        moving: Map<String, CloudItem>,
        delivered: Map<String, CloudItem>,
        isElsewhere: (SyncEntry) -> Boolean,
    ): List<SyncEntry> {
        val renamed = folders.filter { row -> (row.remotePath ?: row.path) != moving.getValue(checkNotNull(row.remoteId)).path }
        if (renamed.isEmpty()) return emptyList()
        val ids = delivered.values.mapTo(HashSet()) { it.id }
        return renamed.flatMap { folder ->
            val taken = isElsewhere(folder) || delivered[folder.remotePath ?: folder.path]?.let { !it.deleted && it.id != folder.remoteId } == true
            db.getEntriesByPrefix(folder.path + "/").filter { (taken || !it.isHydrated) && it.remoteId != null && it.remotePath == null && it.remoteId !in ids }
        }
    }

    // An item below a folder that could not move yet is where that folder is.
    private fun placeOf(
        path: String,
        places: Map<String, String>,
    ): String = if (places.isEmpty()) path else (sequenceOf(path) + ancestors(path)).firstOrNull { it in places }?.let { places.getValue(it) + path.removePrefix(it) } ?: path

    private fun isPresent(path: String): Boolean = resolved(path)?.let { Files.exists(it, NOFOLLOW_LINKS) } == true

    private fun resolved(path: String): Path? = safeResolveLocalOrNull(syncRoot, path)

    private fun movesWithAFolder(
        from: String,
        to: String,
        folders: Map<String, String>,
    ): Boolean {
        if (folders.isEmpty()) return false
        var cut = from.lastIndexOf('/')
        while (cut > 0) {
            val folder = folders[from.substring(0, cut)]
            if (folder != null && to == folder + from.substring(cut)) return true
            cut = from.lastIndexOf('/', cut - 1)
        }
        return false
    }
}

internal fun ancestors(path: String): Sequence<String> = generateSequence(path.substringBeforeLast('/', "")) { it.substringBeforeLast('/', "") }.takeWhile { it.isNotEmpty() }

/** Writes back the [rows] whose path a prefix rename left free, each with its mark. */
internal fun StateDatabase.putBack(rows: Map<SyncEntry, String?>) {
    for ((entry, mark) in rows) {
        if (getEntry(entry.path) != null) continue
        upsertEntry(entry)
        if (mark != null) setPendingLocal(entry.path, mark)
    }
}

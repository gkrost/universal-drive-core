package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.PlacedNamespace
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path

/** #1751: the merge moves a renamed item's row and marks it with the old path. The next pass moves the file before it scans, or it would undo the rename in the cloud. */
internal class PlannedMoves(
    private val db: StateDatabase,
    private val placeholder: PlaceholderManager,
    private val syncRoot: Path,
) {
    private val log = LoggerFactory.getLogger(PlannedMoves::class.java)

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
        val marks = db.pendingLocalMarks().associate { (row, mark) -> row.remoteId to mark }
        val left = undeliveredBelow(before.values.filter { it.isFolder }, moving.values.associateBy { it.id }, delivered)
        merge()
        if (before.isEmpty()) return
        val moved = db.getEntriesByRemoteIds(before.keys).filter { (id, row) -> row.path != before.getValue(id).path && !PlacedNamespace.isRootId(id) }
        val folders = moved.filterValues { it.isFolder }.entries.associate { (id, row) -> before.getValue(id).path to row.path }
        for (row in left) {
            val folder = ancestors(row.path).firstOrNull { it in folders } ?: continue
            db.upsertEntry(row.copy(path = folders.getValue(folder) + row.path.removePrefix(folder)), keepMarks = true)
        }
        val items = moving.values.associateBy { it.id }
        for ((id, row) in moved) {
            val old = before.getValue(id)
            // #1796: the bytes are the old ones, also when the plan fetches nothing because the item at the new name read the same.
            if (row.isHydrated && Reconciler.renamedContentChanged(items.getValue(id), old)) db.upsertEntry(row.copy(isHydrated = false), keepMarks = true)
            if (movesWithAFolder(old.path, row.path, folders)) continue
            val mark = marks[id]
            val from = mark?.let(PendingLocal::moveFrom) ?: old.path
            val keep = held && mark?.let(PendingLocal::isPlanned) == true
            if (from != row.path && (keep || isPresent(from))) db.setPendingLocal(row.path, PendingLocal.planned(from))
        }
    }

    // Only the merge can tell the rows of a folder that is renamed without them from those of a new item that takes its name. A row
    // without its bytes follows the folder in any case: [settleRows] could not place it later.
    private fun undeliveredBelow(
        folders: List<SyncEntry>,
        moving: Map<String, CloudItem>,
        delivered: Map<String, CloudItem>,
    ): List<SyncEntry> {
        val renamed = folders.filter { row -> (row.remotePath ?: row.path) != moving.getValue(checkNotNull(row.remoteId)).path }
        if (renamed.isEmpty()) return emptyList()
        val ids = delivered.values.mapTo(HashSet()) { it.id }
        return renamed.flatMap { folder ->
            val taken = delivered[folder.remotePath ?: folder.path]?.let { !it.deleted && it.id != folder.remoteId } == true
            db.getEntriesByPrefix(folder.path + "/").filter { (taken || !it.isHydrated) && it.remoteId != null && it.remotePath == null && it.remoteId !in ids }
        }
    }

    /** Moves what earlier passes left. True when some moves are left to the plan's retry: nothing may be transferred before that plan. */
    fun finish(
        skip: (SyncEntry) -> Boolean,
        quietly: (from: String, to: String, move: () -> Unit) -> Unit,
    ): Boolean {
        val open = db.pendingLocalMarks().filter { (row, mark) -> PendingLocal.isPlanned(mark) && !skip(row) }.map { (row, mark) -> row to checkNotNull(PendingLocal.moveFrom(mark)) }
        val bySource = open.associateBy { (_, from) -> from }
        val seen = HashSet<String>()
        val folders = LinkedHashMap<String, String>()
        var left = false

        fun finishOne(
            row: SyncEntry,
            markedFrom: String,
        ) {
            if (!seen.add(row.path)) return
            for (path in ancestors(row.path) + row.path) bySource[path]?.let { (occupant, itsSource) -> finishOne(occupant, itsSource) }
            val from = folders.entries.fold(markedFrom) { path, (old, new) -> if (path.startsWith("$old/")) new + path.removePrefix(old) else path }
            // Nothing at the old path: the move ran before its pass died, or the user took the item away since.
            if (!isPresent(from) || move(from, row.path, quietly)) {
                if (row.isFolder) folders[from] = row.path
                db.batch { settleRows(row, from) }
            } else {
                db.setPendingLocal(row.path, PendingLocal.move(from))
                left = true
            }
        }
        for ((row, from) in open.sortedBy { (row, _) -> row.path.count { it == '/' } }) finishOne(row, from)
        return left
    }

    // The prefix rename first drops the rows at and below its target: what the merge put there comes back, with its marks. So do the
    // rows of a new item at the old path, which has no bytes in the folder yet: those stay where the cloud has them.
    private fun settleRows(
        row: SyncEntry,
        from: String,
    ) {
        if (row.isFolder) {
            val taker = db.getEntry(from)?.takeIf { it.remoteId != null && it.remoteId != row.remoteId }
            val staying = if (taker == null) emptyList() else db.getEntriesByPrefix("$from/").filter { !it.isHydrated || db.pendingLocalMarkAt(it.path) != null } + taker
            val merged = db.getEntriesByPrefix(row.path + "/").filter { it.remoteId != null } + listOfNotNull(db.getEntry(row.path))
            val kept = (merged + staying).associateWith { db.pendingLocalMarkAt(it.path) }
            for (entry in staying) db.deleteEntry(entry.path)
            db.renamePrefix(from, row.path)
            db.putBack(kept)
        }
        db.clearPendingLocal(row.path)
    }

    private fun move(
        from: String,
        to: String,
        quietly: (from: String, to: String, move: () -> Unit) -> Unit,
    ): Boolean {
        try {
            val source = resolved(from) ?: return false
            val target = resolved(to) ?: return false
            if (Files.exists(target, NOFOLLOW_LINKS) && !Files.isSameFile(source, target)) return false
            quietly(from, to) {
                Files.createDirectories(target.parent)
                placeholder.moveLocal(source, target, replaceExisting = false)
            }
            LogPath.info(log, "Finished the move of {} to {} that an earlier pass left", LogPath.hashed(from), LogPath.hashed(to))
            return true
        } catch (e: IOException) {
            LogPath.warn(log, "Could not finish the move of {} to {} ({}: {}); the plan retries it", LogPath.hashed(from), LogPath.hashed(to), e.javaClass.simpleName, LogPath.atDebug(e.message))
            return false
        }
    }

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

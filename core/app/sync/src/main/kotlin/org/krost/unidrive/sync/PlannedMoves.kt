package org.krost.unidrive.sync

import org.krost.unidrive.engine.PlacedNamespace
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path

/**
 * #1751: the merge moves a renamed item's row before its pass moves the file, and marks it with the old path. A pass that finds
 * the mark moves the file before it scans, or the scan reads a local rename back and the plan undoes the rename in the cloud.
 */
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
        ids: Collection<String>,
        merge: () -> Unit,
    ) {
        val before = db.getEntriesByRemoteIds(ids)
        val marks = db.pendingLocalMarks().associate { (row, mark) -> row.remoteId to mark }
        merge()
        if (before.isEmpty()) return
        val moved = db.getEntriesByRemoteIds(before.keys).filter { (id, row) -> row.path != before.getValue(id).path && !PlacedNamespace.isRootId(id) }
        val folders = moved.filterValues { it.isFolder }.entries.associate { (id, row) -> before.getValue(id).path to row.path }
        for ((id, row) in moved) {
            val old = before.getValue(id)
            if (movesWithAFolder(old.path, row.path, folders)) continue
            val mark = marks[id]
            val from = mark?.let(PendingLocal::moveFrom) ?: old.path
            val keep = held && mark?.let(PendingLocal::isPlanned) == true
            if (from != row.path && (keep || isPresent(from))) db.setPendingLocal(row.path, PendingLocal.planned(from))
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
            bySource[row.path]?.let { (occupant, itsSource) -> finishOne(occupant, itsSource) }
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

    fun warnOfUndoneRenames(
        plan: List<SyncAction>,
        warn: (String) -> Unit,
    ) {
        val open = db.pendingLocalMarks().filter { (_, mark) -> PendingLocal.isPlanned(mark) }
        if (open.isEmpty()) return
        val restored = plan.filter { it is SyncAction.MoveRemote || it is SyncAction.Upload || it is SyncAction.CreateRemoteFolder }.mapTo(HashSet()) { it.path }
        val movedOn = plan.filterIsInstance<SyncAction.MoveRemote>().associate { it.fromPath to it.path }
        val deleted = plan.filterIsInstance<SyncAction.DeleteRemote>().mapTo(HashSet()) { it.path }
        for ((row, mark) in open) {
            val from = checkNotNull(PendingLocal.moveFrom(mark))
            if (from !in restored || movedOn.getOrDefault(row.path, from) != from) continue
            LogPath.warn(log, "Upload-only pass: the cloud renamed {} to {} and gets the old name back", LogPath.hashed(from), LogPath.hashed(row.path))
            val gone = if (row.path in deleted) " and ${row.path} is deleted there" else ""
            warn(
                "$from was renamed to ${row.path} in the cloud. An upload-only pass keeps this computer's names, so the cloud gets $from back$gone. " +
                    "To keep a new name from the cloud, run a normal sync before the next upload-only one.",
            )
        }
    }

    // The prefix rename first drops the rows at and below its target: what the merge put there comes back, with its marks.
    private fun settleRows(
        row: SyncEntry,
        from: String,
    ) {
        if (row.isFolder) {
            val merged = (db.getEntriesByPrefix(row.path + "/").filter { it.remoteId != null } + listOfNotNull(db.getEntry(row.path))).associateWith { db.pendingLocalMarkAt(it.path) }
            db.renamePrefix(from, row.path)
            for ((entry, mark) in merged) {
                if (db.getEntry(entry.path) != null) continue
                db.upsertEntry(entry)
                if (mark != null) db.setPendingLocal(entry.path, mark)
            }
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

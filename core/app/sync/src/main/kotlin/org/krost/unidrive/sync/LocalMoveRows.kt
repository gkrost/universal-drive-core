package org.krost.unidrive.sync

import kotlinx.coroutines.delay
import org.krost.unidrive.engine.PlacedNamespace
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry

internal class LocalMoveRows(
    private val db: StateDatabase,
    private val isPresent: (String) -> Boolean,
) {
    val replaced = ReplacedFiles(db)
    var isLeftOut: (SyncEntry) -> Boolean = { false }
    var stepRows = STEP_ROWS
    var holdMs = HOLD_MS
    var clock: () -> Long = { System.nanoTime() / 1_000_000 }
    var afterStep: () -> Unit = {}

    fun open(skip: (SyncEntry) -> Boolean): List<OpenMove> =
        db.pendingLocalMarks().mapNotNull { (row, mark) -> PendingLocal.placeOf(mark)?.takeIf { isMovable(row) }?.let { OpenMove(row, mark, it, skip(row), isLeftOut(row)) } }.sortedBy { depthOf(it.at) }

    // Rows the merge left at a folder's old path follow in steps, so that a big folder does not hold the database; at every step they say where the bytes are.
    suspend fun bringAlong(skip: (SyncEntry) -> Boolean) {
        val innerFirst = open(skip).filter { it.row.isFolder && !it.fixed }.asReversed()
        if (innerFirst.isEmpty()) return
        val marks = db.pendingLocalMarks().associateTo(HashMap()) { (row, own) -> row.path to own }
        for (folder in innerFirst) {
            val from = folder.markedAt
            if (db.getEntry(from)?.remoteId.let { it != null && it != folder.id }) continue
            val rows = db.getEntriesByPrefix("$from/").filter { row -> row.remoteId != null && row.isHydrated && marks[row.path]?.let(PendingLocal::placeOf) == null }
            if (rows.isEmpty()) continue
            val to = db.getEntryByRemoteId(folder.id)?.path ?: continue
            inSteps(rows) { row -> follow(row, to, to + row.path.substring(from.length), marks) }
        }
    }

    private fun follow(
        row: SyncEntry,
        folder: String,
        path: String,
        marks: HashMap<String, String>,
    ) {
        val mark = marks.remove(row.path)
        val occupant = db.getEntry(path)?.takeIf { it.remoteId != null && it.remoteId != row.remoteId }
        if (occupant != null) {
            val stays = !isGoneAt(path, marks[path]) || mark?.let(PendingLocal::isDelete) == true
            val (gone, itsMark) = if (stays) row to mark else occupant to marks.remove(path)
            if (gone.isFolder || itsMark?.let(PendingLocal::isDelete) == true) replaced.add(listOf(gone to (itsMark?.let(PendingLocal::placeOf) ?: gone.path)))
            db.dropRowOf(gone)
            if (stays) return
        }
        db.upsertEntry(row.copy(path = path), keepMarks = true)
        // Another folder's mark would speak for this row: it needs one of its own.
        val apart = hasBytes(row) && ancestors(path).takeWhile { it != folder }.any { above -> marks[above]?.let(PendingLocal::placeOf) != null }
        val plain = mark == null || mark == PendingLocal.untried(PendingLocal.DELETE)
        val own = if (apart && plain) PendingLocal.placedAt(mark.orEmpty(), row.path, 0) else mark
        if (own != null) { db.setPendingLocal(path, own); marks[path] = own }
    }

    // It was deleted, or was in the folder whose name the renamed one takes and is not delivered under it.
    private fun isGoneAt(
        path: String,
        mark: String?,
    ): Boolean = mark != null && (PendingLocal.isDelete(mark) || PendingLocal.placeOf(mark) == path)

    fun replacedFiles(skip: (SyncEntry) -> Boolean): List<ReplacedFile> = replaced.read().onEach { it.skipped = db.getEntry(it.at)?.let(skip) == true }

    fun write(
        all: List<OpenMove>,
        gone: List<ReplacedFile>,
        markOf: (OpenMove) -> String,
    ) {
        val filesChanged = gone.any { it.done || it.at != it.markedAt }
        val movesChanged = all.any { it.done || it.at != it.markedAt || it.problem != null }
        if (!filesChanged && !movesChanged) return
        db.batch {
            for (one in all) if (one.done) settle(one) else if (one.isOpen || (one.fixed && one.at != one.markedAt)) db.setPendingLocal(one.to, markOf(one))
            if (filesChanged) replaced.write(gone)
        }
    }

    /** What is at [path] is what the row there describes, if that row waits for no move of its own. */
    fun describes(file: ReplacedFile): Boolean = db.getEntry(file.at)?.takeIf { it.remoteId != null && it.isFolder == file.isFolder }?.let(::hasBytes) == true

    fun awaitsFileAt(path: String): Boolean = db.awaitsFileAt(path)

    fun isFile(path: String): Boolean = db.getEntry(path)?.let { it.remoteId != null && !it.isFolder && hasBytes(it) } == true

    private suspend fun inSteps(
        rows: List<SyncEntry>,
        write: (SyncEntry) -> Unit,
    ) {
        val steps = rows.chunked(stepRows)
        var next = 0
        while (next < steps.size) {
            db.batch {
                val since = clock()
                do steps[next++].forEach(write) while (next < steps.size && clock() - since < holdMs)
            }
            afterStep()
            if (next < steps.size) delay(ScanWriteBatch.YIELD_MS)
        }
    }

    private fun settle(one: OpenMove) {
        val mark = db.pendingLocalMarkAt(one.to) ?: return
        val place = PendingLocal.placeOf(mark) ?: return
        if (PendingLocal.isDelete(mark)) db.setPendingLocal(one.to, PendingLocal.untried(PendingLocal.DELETE)) else db.clearPendingLocal(one.to)
        for (left in setOf(one.markedAt, place)) {
            val taker = db.getEntry(left)
            if (taker != null && taker.remoteId == null) db.deleteEntry(left)
            if (!one.row.isFolder) continue
            // The folders other items have there now went away with this one.
            for (row in db.getEntriesByPrefix("$left/")) if (row.remoteId == null) db.deleteEntry(row.path) else if (!row.isHydrated) oweFolder(row)
            if (taker?.remoteId != null && taker.remoteId != one.id) oweFolder(taker)
        }
    }

    private fun oweFolder(row: SyncEntry) {
        if (row.isFolder && !isPresent(row.path) && db.pendingLocalMarkAt(row.path) == null) db.setPendingLocal(row.path, PendingLocal.untried(PendingLocal.MKDIR))
    }

    private fun isMovable(row: SyncEntry) = row.remoteId != null && !PlacedNamespace.isRootId(row.remoteId)

    companion object {
        const val STEP_ROWS = 500
        const val HOLD_MS = 250L
    }
}

/** Whether the item was ever here. One that was not has no place, whatever a folder's mark says about the paths below it. */
internal fun hasBytes(row: SyncEntry): Boolean = row.isFolder || row.isHydrated || row.localMtime != null

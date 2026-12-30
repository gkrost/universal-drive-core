package org.krost.unidrive.sync

import kotlinx.coroutines.delay
import org.krost.unidrive.engine.PlacedNamespace
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry

internal class LocalMoveRows(
    private val db: StateDatabase,
    private val isPresent: (String) -> Boolean,
) {
    var stepRows = STEP_ROWS
    var holdMs = HOLD_MS
    var clock: () -> Long = { System.nanoTime() / 1_000_000 }
    var afterStep: () -> Unit = {}

    fun open(skip: (SyncEntry) -> Boolean): List<OpenMove> =
        db.pendingLocalMarks().mapNotNull { (row, mark) -> PendingLocal.placeOf(mark)?.takeIf { isMovable(row) }?.let { OpenMove(row, mark, it, skip(row)) } }.sortedBy { depthOf(it.at) }

    // Rows the merge left at a folder's old path follow in steps, so that a big folder does not hold the database; at every step they say where the bytes are.
    suspend fun bringAlong(skip: (SyncEntry) -> Boolean) {
        val innerFirst = open(skip).filter { it.row.isFolder && !it.fixed }.asReversed()
        for (folder in innerFirst) {
            val from = folder.markedAt
            if (db.getEntry(from)?.remoteId.let { it != null && it != folder.id }) continue
            val rows = db.getEntriesByPrefix("$from/").filter { it.remoteId != null }
            if (rows.isEmpty()) continue
            val to = db.getEntryByRemoteId(folder.id)?.path ?: continue
            val marks = db.pendingLocalMarks().associate { (row, own) -> row.path to own }
            inSteps(rows) { row ->
                val path = to + row.path.substring(from.length)
                db.upsertEntry(row.copy(path = path), keepMarks = true)
                marks[row.path]?.let { db.setPendingLocal(path, it) }
            }
        }
    }

    fun write(
        all: List<OpenMove>,
        markOf: (OpenMove) -> String,
    ) {
        if (all.none { it.done || it.at != it.markedAt || it.problem != null }) return
        db.batch { for (one in all) if (one.done) settle(one) else if (one.isOpen) db.setPendingLocal(one.to, markOf(one)) }
    }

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
            db.getEntriesByPrefix("$left/").filter { it.remoteId == null }.forEach { db.deleteEntry(it.path) }
            // The folder another item has there now went away with this one.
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

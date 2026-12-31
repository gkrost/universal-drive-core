package org.krost.unidrive.sync

import kotlinx.coroutines.delay
import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.DuplicateNames
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry

/**
 * Merges a gather into state.db, a large one in several transactions with pauses for other writers ([ScanWriteBatch]), #1715. Each
 * marks its own waiting rows: a row committed as in sync over old bytes sends the next local edit over the newer cloud version.
 * Items that move or replace another row, or take a path whose bytes have not left yet, share the last one: half a renamed folder reads as a deletion of the rest.
 */
internal class MirrorMerge(
    private val db: StateDatabase,
    private val gather: RemoteGather,
    private val moves: PlannedMoves,
    private val markAwaiting: (List<Pair<SyncEntry, CloudItem>>) -> Unit,
) {
    var chunkRows = CHUNK_ROWS
    var holdMs = HOLD_MS
    var clock: () -> Long = { System.nanoTime() / 1_000_000 }
    var afterCommit: () -> Unit = {}

    suspend fun run(
        changes: Map<String, CloudItem>,
        awaiting: List<Pair<SyncEntry, CloudItem>>,
        plan: List<SyncAction> = emptyList(),
        proof: GoneProof? = null,
    ) {
        val newFolders = plan.filterIsInstance<SyncAction.CreatePlaceholder>().filter { it.remoteItem.isFolder }.associate { it.remoteItem.id to it.path }
        if (changes.size <= chunkRows) {
            db.batch {
                moves.record(changes, changes, plan, proof) { gather.updateRemoteEntries(changes) }
                oweFolders(newFolders, changes.values)
                markAwaiting(awaiting)
                forgetDeletesOf(changes)
            }
            afterCommit()
            return
        }
        val aliases = gather.canonicalToLocalTop(changes)
        val waiting = awaiting.groupByTo(HashMap()) { it.second.id }
        val together = HashSet<String>()
        val places = db.pendingLocalMarks().mapNotNullTo(HashSet()) { (_, mark) -> PendingLocal.placeOf(mark) }
        val chunks = changes.entries.filterNot { it.value.deleted }.sortedBy { (path, _) -> path.count { it == '/' } }.chunked(chunkRows)
        var next = 0
        while (next < chunks.size) {
            db.batch {
                val since = clock()
                do {
                    val chunk = chunks[next++]
                    val rows = db.getEntriesByRemoteIds(chunk.map { it.value.id })
                    val (alone, others) = chunk.partition { (path, item) -> path !in places && touchesOnlyItsRow(path, item, rows[item.id]) }
                    others.mapTo(together) { it.key }
                    gather.updateRemoteEntries(alone.associate { it.key to it.value }, aliases, changes)
                    oweFolders(newFolders, alone.map { it.value })
                    markAwaiting(alone.flatMap { waiting.remove(it.value.id).orEmpty() })
                } while (next < chunks.size && clock() - since < holdMs)
            }
            afterCommit()
            delay(ScanWriteBatch.YIELD_MS)
        }
        db.batch {
            val moving = changes.filterKeys { it in together }
            moves.record(moving, changes, plan, proof) { gather.updateRemoteEntries(moving, aliases, changes) }
            oweFolders(newFolders, moving.values)
            markAwaiting(waiting.values.flatten())
            forgetDeletesOf(changes)
        }
        afterCommit()
    }

    private fun oweFolders(
        planned: Map<String, String>,
        merged: Collection<CloudItem>,
    ) {
        for (path in merged.mapNotNull { planned[it.id] }) if (db.pendingLocalMarkAt(path) == null) db.setPendingLocal(path, PendingLocal.untried(PendingLocal.MKDIR))
    }

    // The plan does the same, but not for a path it skips: an excluded one, or one outside this run's scope.
    private fun forgetDeletesOf(changes: Map<String, CloudItem>) {
        val marked = db.pendingLocalMarks()
        if (marked.isEmpty()) return
        val alive = changes.values.filterNot { it.deleted }.mapTo(HashSet()) { it.id }
        for ((row, _) in marked) if (row.remoteId in alive) db.clearDeleteMark(row.path)
    }

    private fun touchesOnlyItsRow(
        path: String,
        item: CloudItem,
        row: SyncEntry?,
    ): Boolean =
        when {
            item.id.isEmpty() || path != item.path -> false
            row == null -> db.getEntryByRemotePath(path)?.remoteId == null
            else ->
                row.isFolder == item.isFolder && (row.remotePath ?: row.path) == PathNormalizer.nfc(path) &&
                    DuplicateNames.keyOf(row.path, row.remotePath) == null
        }

    companion object {
        const val CHUNK_ROWS = 1_000
        const val HOLD_MS = 1_000L
    }
}

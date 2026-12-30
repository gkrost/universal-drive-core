package org.krost.unidrive.sync

import kotlinx.coroutines.delay
import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.DuplicateNames
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.sync.model.SyncEntry

/**
 * Merges what the mirror's gather found into state.db, a large change set in several transactions (#1715).
 *
 * A row must never be committed with the cloud's new version and as in sync while its file holds the old bytes: the next
 * local edit would go up over the newer version (archive#1043). So the transaction that updates a row also marks it as
 * waiting for its content. Only items that touch no row but their own are spread over transactions. Items that move or
 * replace another row share the last one: half a renamed folder reads as a local deletion of the rest.
 */
internal class MirrorMerge(
    private val db: StateDatabase,
    private val gather: RemoteGather,
    private val markAwaiting: (List<Pair<SyncEntry, CloudItem>>) -> Unit,
) {
    var chunkRows = CHUNK_ROWS
    var holdMs = HOLD_MS
    var clock: () -> Long = { System.nanoTime() / 1_000_000 }
    var afterCommit: () -> Unit = {}

    suspend fun run(
        changes: Map<String, CloudItem>,
        awaiting: List<Pair<SyncEntry, CloudItem>>,
    ) {
        if (changes.size <= chunkRows) {
            db.batch {
                gather.updateRemoteEntries(changes)
                markAwaiting(awaiting)
            }
            afterCommit()
            return
        }
        val aliases = gather.canonicalToLocalTop(changes)
        val waiting = awaiting.groupByTo(HashMap()) { it.second.id }
        val together = HashSet<String>()
        var pausedAt = clock()
        val parentsFirst = changes.entries.filterNot { it.value.deleted }.sortedBy { (path, _) -> path.count { it == '/' } }
        for (chunk in parentsFirst.chunked(chunkRows)) {
            db.batch {
                val rows = db.getEntriesByRemoteIds(chunk.map { it.value.id })
                val (alone, others) = chunk.partition { (path, item) -> touchesOnlyItsRow(path, item, rows[item.id]) }
                others.mapTo(together) { it.key }
                gather.updateRemoteEntries(alone.associate { it.key to it.value }, aliases, changes)
                markAwaiting(alone.flatMap { waiting.remove(it.value.id).orEmpty() })
            }
            afterCommit()
            if (clock() - pausedAt >= holdMs) {
                delay(ScanWriteBatch.YIELD_MS)
                pausedAt = clock()
            }
        }
        db.batch {
            gather.updateRemoteEntries(changes.filterKeys { it in together }, aliases, changes)
            markAwaiting(waiting.values.flatten())
        }
        afterCommit()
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

        // SQLite's busy handler polls: without a pause a waiting process would hardly ever meet the gap between two chunks.
        const val HOLD_MS = 1_000L
    }
}

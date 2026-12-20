package org.krost.unidrive.engine

import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/** #1597: holds back a delivery that would move a row the engine changed locally since [listingBegan]; mount merge only. */
class LocalMoves(
    private val db: StateDatabase,
    private val log: Logger,
) {
    @Volatile
    private var listedSince: Instant? = null

    private val keptBack: MutableSet<String> = ConcurrentHashMap.newKeySet()

    fun listingBegan(at: Instant) {
        listedSince = at
        keptBack.clear()
    }

    fun keepsBack(
        row: SyncEntry,
        deliveredAt: String,
    ): Boolean {
        val since = listedSince?.toEpochMilli() ?: return false
        val above = foldersAbove(row.path)
        val changed = (listOf(row) + db.getEntriesByPaths(above).values).firstOrNull { changedLocallySince(it, since) } ?: return false
        if (keptBack.add(deliveredAt) && changed === row) {
            LogPath.info(
                log,
                "a listing older than the engine's own change of {} is not applied to it: it still shows {}; the next listing decides",
                LogPath.hashed(row.path),
                LogPath.hashed(deliveredAt),
            )
        }
        return true
    }

    fun keptBack(deliveredAt: String): Boolean = deliveredAt in keptBack

    private fun changedLocallySince(
        row: SyncEntry,
        since: Long,
    ): Boolean = row.changedBy == "local" && (row.changedAtMs ?: return false) >= since

    private fun foldersAbove(path: String): List<String> =
        generateSequence(path.substringBeforeLast('/', "")) { it.substringBeforeLast('/', "") }.takeWhile { it.isNotEmpty() }.toList()
}

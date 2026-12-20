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

    private val retired = ConcurrentHashMap<String, Pair<String, Long>>()

    fun listingBegan(at: Instant) {
        val oldest = minOf(listedSince?.toEpochMilli() ?: Long.MIN_VALUE, at.toEpochMilli())
        retired.values.removeIf { it.second < oldest }
        listedSince = at
        keptBack.clear()
    }

    /** #1599: a path-keyed move of the engine's gave the item of [fromId] the key [toId]; an older listing still names [fromId]. */
    fun rekeyed(
        fromId: String,
        toId: String,
    ) {
        retired[fromId] = toId to System.currentTimeMillis()
    }

    /** [seen] with the key that now holds each item of it whose key a move retired since the listing began. */
    fun withRekeyed(seen: MutableSet<String>): MutableSet<String> {
        if (retired.isEmpty()) return seen
        for (from in retired.keys) if (from in seen) successor(from)?.let { seen += it }
        return seen
    }

    /** Whether a delivery of [id], a key a move retired since the listing began, at [deliveredAt] is held back as [keepsBack] holds. */
    fun keepsBackRetired(
        id: String,
        deliveredAt: String,
    ): Boolean {
        val row = successor(id)?.let(db::getEntryByRemoteId) ?: return false
        return keepsBack(row, deliveredAt)
    }

    private fun successor(id: String): String? {
        val since = listedSince?.toEpochMilli() ?: return null
        var key = id
        repeat(retired.size) {
            key = retired[key]?.takeIf { it.second >= since }?.first ?: return key.takeIf { it != id }
        }
        return key.takeIf { it != id }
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

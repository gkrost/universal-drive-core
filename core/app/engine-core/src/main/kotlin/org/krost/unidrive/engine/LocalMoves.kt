package org.krost.unidrive.engine

import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

/** #1597: holds back a delivery that would move a row the engine changed locally since [listingBegan]; mount merge only. */
class LocalMoves(
    private val db: StateDatabase,
    private val log: Logger,
) {
    @Volatile
    private var listedSince: Instant? = null

    private val keptBack: MutableSet<String> = ConcurrentHashMap.newKeySet()

    private class Move(val from: String, val to: String, val at: Long)

    private val retired = CopyOnWriteArrayList<Move>()

    fun listingBegan(at: Instant) {
        val oldest = minOf(listedSince?.toEpochMilli() ?: Long.MIN_VALUE, at.toEpochMilli())
        retired.removeIf { it.at < oldest }
        listedSince = at
        keptBack.clear()
    }

    /** #1599: a path-keyed move of the engine's gave the item of [fromId] the key [toId]; an older listing still names [fromId]. */
    @Synchronized
    fun rekeyed(
        fromId: String,
        toId: String,
    ) {
        retired += Move(fromId, toId, System.currentTimeMillis())
    }

    /** [seen] with the key that now holds each item of it whose key a move retired since the listing began. */
    fun withRekeyed(seen: MutableSet<String>): MutableSet<String> {
        if (retired.isEmpty()) return seen
        for (from in retired.map { it.from }.toSet()) if (from in seen) seen += successors(from)
        return seen
    }

    /** Whether a delivery of [id], a key a move retired since the listing began, at [deliveredAt] is held back as [keepsBack] holds. */
    fun keepsBackRetired(
        id: String,
        deliveredAt: String,
    ): Boolean {
        return successors(id).mapNotNull(db::getEntryByRemoteId).any { keepsBack(it, deliveredAt) }
    }

    private fun successors(id: String): Set<String> {
        val since = listedSince?.toEpochMilli() ?: return emptySet()
        val moves = retired.filter { it.at >= since }
        return moves.indices
            .filter { moves[it].from == id }
            .mapNotNull { start ->
                var at = start
                var key = moves[at].to
                while (true) key = moves.drop(at + 1).firstOrNull { it.from == key }?.also { at = moves.indexOf(it) }?.to ?: break
                key.takeIf { it != id }
            }.toSet()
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

package org.krost.unidrive.hydration

import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger
import java.time.Duration
import java.time.Instant

/**
 * A strict rmdir found alive rows below that may only lag the cloud, so one walk of the live subtree decides. When the
 * folder is gone, or no row below holds a still-listed id, the rows are reaped as an enumeration would. A row without a
 * cloud id, or a [pinned] one (unsynced bytes, upload slot, open handle), is never reaped: the refusal stands, as it does
 * for a failed walk or a changed row.
 */
internal class RmdirStaleRowSettle(
    private val stateDb: StateDatabase,
    private val mount: MountEngine,
    private val log: Logger,
    private val evictFile: (String) -> Unit,
    private val evictTree: (String) -> Unit,
    private val now: () -> Instant = Instant::now,
    private val pinned: (SyncEntry) -> Boolean,
) {
    private enum class Outcome { LIVE, REAPED, FOLDER_GONE }

    companion object {
        /**
         * A listing can lag a create made elsewhere and hide a child that is there. Internxt's read-after-write window is
         * 1-3 s (`FolderUuidCache`) and probes saw no listing lag at 1.0-1.6 s resolution; 10 s is margin over both. Not
         * `RemoteGather.LAGGING_LISTING_WINDOW` (2 h), which bounds this mount's own delete receipts.
         */
        val SETTLE_LISTING_LAG_WINDOW: Duration = Duration.ofSeconds(10)

        /**
         * The first row written from the cloud within the window, by [SyncEntry.lastSynced] (stamped by every write, so
         * no older than the last sighting). Exactly the window old is outside.
         */
        internal fun insideLagWindow(rows: List<SyncEntry>, now: Instant): SyncEntry? =
            now.minus(SETTLE_LISTING_LAG_WINDOW).let { edge -> rows.firstOrNull { it.lastSynced.isAfter(edge) } }
    }

    /** Null when the rows below were stale and the delete goes on. */
    suspend fun strict(folder: String, entry: SyncEntry): RmdirResult? =
        when (settle(folder, entry, requireFolderGone = false)) {
            Outcome.LIVE -> refusedNotEmpty(log, folder, recursive = false, "alive_descendants")
            Outcome.FOLDER_GONE -> {
                stateDb.markDeleted(folder)
                evictTree(folder)
                RmdirResult.Ok
            }
            Outcome.REAPED -> null
        }

    /** Without a row there is nothing to delete: only a folder gone in the cloud settles. */
    suspend fun rowless(folder: String): RmdirResult {
        if (settle(folder, entry = null, requireFolderGone = true) != Outcome.FOLDER_GONE) {
            return refusedNotEmpty(log, folder, recursive = false, "alive_descendants")
        }
        evictTree(folder)
        return RmdirResult.Ok
    }

    private suspend fun settle(
        folder: String,
        entry: SyncEntry?,
        requireFolderGone: Boolean,
    ): Outcome {
        val rows = stateDb.getEntriesByPrefix(if (folder == "/") "/" else "$folder/")
        if (!rows.all { it.remoteId != null && !pinned(it) }) return Outcome.LIVE
        if (deferredByLag(folder, rows)) return Outcome.LIVE
        val live =
            runCatching { liveRemoteIdsBelow(folder, entry) }.getOrElse { e ->
                e.rethrowIfCancellation()
                log.debug("#824: rmdir of {}: the live listing failed, the rows below stand: {}", folder, e.message)
                return Outcome.LIVE
            }
        if (live != null && (requireFolderGone || rows.any { it.remoteId in live })) return Outcome.LIVE
        // A not-found for the folder can lag a create too: then its own row is kept.
        if (live == null && entry != null && deferredByLag(folder, listOf(entry))) return Outcome.LIVE
        val reaped = stateDb.markDeletedChunked(rows.map { it.path }, expectedRows = rows.associateBy { it.path }).toHashSet()
        rows.filter { !it.isFolder && it.path in reaped }.forEach { evictFile(it.path) }
        LogPath.info(log, "#824: rmdir of {}: {} of {} row(s) below were gone in the cloud; reaped", LogPath.hashed(folder), reaped.size, rows.size)
        return when {
            reaped.size != rows.size -> Outcome.LIVE
            live == null -> Outcome.FOLDER_GONE
            else -> Outcome.REAPED
        }
    }

    private fun deferredByLag(folder: String, rows: List<SyncEntry>): Boolean {
        val recent = insideLagWindow(rows, now()) ?: return false
        log.debug("#824: rmdir of {}: settle deferred by the lag window: {} was written from the cloud at {}", folder, recent.path, recent.lastSynced)
        return true
    }

    // Cloud ids below [folder]; null when the folder is gone. A repeating listing throws.
    private suspend fun liveRemoteIdsBelow(
        folder: String,
        entry: SyncEntry?,
    ): Set<String>? {
        val root = mount.remotePathOf(folder, entry)
        val pending = ArrayDeque<String>().apply { add(root) }
        val visited = mutableSetOf<String>()
        val live = HashSet<String>()
        while (pending.isNotEmpty()) {
            val next = pending.removeFirst()
            if (!visited.add(next)) throw UnobservedChildException(UnobservedChildException.REPEATED_LISTING, next)
            val children = mount.snapshotListing(next, root) ?: return null
            for (child in children.filter { !it.deleted && !it.trashed }) {
                live += child.id
                if (child.isFolder) pending.add(child.path)
            }
        }
        return live
    }
}

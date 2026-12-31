package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.LocalMoves
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.rekeyAlive
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger

/**
 * What a row takes from the item its cloud move returned. A move changes no byte but can change what is reported:
 * Internxt's hash is its write token `<uuid>|<modificationTime>|<size>` and the server stamps a new time, so a row left
 * with the old token would read the move as new content. The row takes hash, version, time and content id only when the
 * item provably holds its bytes ([keepsBytes]); otherwise another device's version would pass for the row's own for ever.
 */
internal object MoveRecord {
    /**
     * The row at [newPath] takes what it takes from [moved]; [before] is the row before the move, [heldBefore] the
     * version the cloud held right before it, where [versionHeldBefore] found it the row's. A folder takes only its new
     * key and its rows theirs; [moves] learns each key.
     */
    fun follow(
        db: StateDatabase,
        before: SyncEntry?,
        newPath: String,
        moved: CloudItem,
        heldBefore: CloudItem?,
        moves: LocalMoves? = null,
    ) {
        if (before == null) return
        // One transaction, so no writer replaces the destination row in between.
        db.batch {
            val row = db.getEntry(newPath) ?: return@batch
            // The move is the engine's own; its stamp holds back an older listing.
            val taken = if (moved.isFolder) null else recorded(before, row, moved, heldBefore)
            if (moved.isFolder) PathKeys.rekeyBelow(db, before, row, moved, moves)
            val rekeyed = rekeys(before, row, moved) && db.rekeyAlive(row.path, row.remoteId.orEmpty(), moved.id)
            if (rekeyed) moves?.rekeyed(row.remoteId.orEmpty(), moved.id)
            val written = (taken ?: row).let { if (rekeyed) it.copy(remoteId = moved.id) else it }
            db.upsertEntry(written.stampedLocal(), keepMarks = true)
        }
    }

    // A move can give a new id (S3 copies to the new key and deletes the old); a row left with the dead key deletes
    // nothing on unlink. The row takes the new id in place ([rekeyAlive]).
    private fun rekeys(
        before: SyncEntry,
        row: SyncEntry,
        moved: CloudItem,
    ): Boolean = before.remoteId != null && row.remoteId == before.remoteId && moved.id != before.remoteId

    // Null when the row takes nothing.
    private fun recorded(
        before: SyncEntry,
        row: SyncEntry,
        moved: CloudItem,
        heldBefore: CloudItem?,
    ): SyncEntry? =
        when {
            keepsBytes(before, moved, heldBefore) ->
                row.copy(
                    remoteHash = moved.hash,
                    remoteVersion = moved.version,
                    remoteModified = moved.modified ?: row.remoteModified,
                    remoteContentId = moved.contentId ?: row.remoteContentId,
                    // A move keeps the id, so the stored object moves with the answer.
                    storedObject = moved.storedObject ?: row.storedObject,
                )
            // A move gives a new write token (OneDrive's eTag): the next edit is based on it.
            before.remoteVersion != null && moved.version != before.remoteVersion -> row.copy(remoteVersion = moved.version)
            else -> null
        }

    // Same item and size, and the same stored object where both name one, else [heldBefore] was the row's version.
    private fun keepsBytes(
        entry: SyncEntry,
        moved: CloudItem,
        heldBefore: CloudItem?,
    ): Boolean {
        if (moved.isFolder || moved.id != entry.remoteId || moved.size != entry.remoteSize) return false
        val recorded = entry.remoteContentId
        if (recorded != null && moved.contentId != null) return recorded == moved.contentId
        return heldBefore != null && (heldBefore.contentId == null || moved.contentId == null || heldBefore.contentId == moved.contentId)
    }

    /**
     * The item at [oldRemote] right before a move, when it is [entry]'s version and only this lookup can tell later: a
     * file without a stored object, on a provider without a content hash (Internxt). Null otherwise or on failure.
     */
    @Suppress("TooGenericExceptionCaught") // a failed lookup proved nothing
    suspend fun versionHeldBefore(
        provider: CloudProvider,
        entry: SyncEntry?,
        oldRemote: String,
        log: Logger,
    ): CloudItem? {
        if (entry == null || entry.isFolder || entry.remoteContentId != null) return null
        if (entry.remoteId == null || provider.hashAlgorithm() != null) return null
        val token = entry.remoteHash?.takeIf { it.isNotEmpty() } ?: return null
        val current =
            try {
                provider.getMetadata(oldRemote)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.debug("rename: cloud lookup for {} failed ({}); the row keeps its version", oldRemote, e.javaClass.simpleName)
                return null
            }
        val same = !current.isFolder && current.id == entry.remoteId && current.size == entry.remoteSize && current.hash == token
        return current.takeIf { same && it.version == entry.remoteVersion }
    }
}

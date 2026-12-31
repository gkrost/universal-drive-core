package org.krost.unidrive.hydration

import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.LocalMoves
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.rekeyAlive

/**
 * A path-keyed provider (S3 `a/b/`, localfs `/a/b`) gives a moved item, and everything below a moved folder, a new key.
 * Only an id that is its own remote path under a fixed prefix is derived; id-keyed ids are never touched.
 */
internal object PathKeys {
    /** The key of the item at [newRemote] when [id] is the key of [oldRemote]; null when [id] is not a path key. */
    fun moved(
        id: String,
        oldRemote: String,
        newRemote: String,
    ): String? {
        val slash = if (id.endsWith('/')) "/" else ""
        val base = id.removeSuffix("/")
        val rel = oldRemote.trim('/')
        if (rel.isEmpty() || !base.endsWith(rel)) return null
        val prefix = base.dropLast(rel.length)
        if (prefix.isNotEmpty() && !prefix.endsWith('/')) return null
        return prefix + newRemote.trim('/') + slash
    }

    /**
     * Rows below a moved folder take their keys from the new prefix (a listing would cost a request per folder), once
     * [moved]'s id proved the folder path-keyed. An id that is no path key is left for the poll.
     */
    fun rekeyBelow(
        db: StateDatabase,
        before: SyncEntry,
        row: SyncEntry,
        moved: CloudItem,
        moves: LocalMoves?,
    ) {
        val oldRemote = before.remotePath ?: before.path
        val newRemote = row.remotePath ?: row.path
        if (moved(before.remoteId ?: return, oldRemote, newRemote) != moved.id) return
        for (below in db.getEntriesByPrefix("${row.path}/")) {
            val id = below.remoteId ?: continue
            val now = below.remotePath ?: below.path
            if (!now.startsWith("$newRemote/")) continue
            val key = moved(id, oldRemote + now.removePrefix(newRemote), now) ?: continue
            if (key != id && db.rekeyAlive(below.path, id, key)) moves?.rekeyed(id, key)
        }
    }
}

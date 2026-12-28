package org.krost.unidrive.engine

import org.krost.unidrive.engine.RemoteGather.RemoteMerge
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger
import java.util.TreeMap

/**
 * gkrost/unidrive-cli#630, the remote half: what the moves of one enumeration amount to as renames the cloud made, so that a
 * rename made elsewhere is one line with the old and the new path (`remote_change state=renamed path=<new> from=<old>`), not
 * an unpaired `changed` for each end.
 *
 * The moves are the merge's own same-id matches (an item met under a new path, [RemoteGather.updateRemoteEntries]), the
 * folders [RemoteGather.moveRenamedFolders] moved with their subtree, and the rows [MergeDisplacement] moved out of the way,
 * in the order the pass applied them. Each row's way through them is followed from where it was before the pass to where it
 * is now, so a parked step or a parent's move in between does not show: a child renamed inside a folder renamed in the same
 * delivery names its path before both. A folder is one line, the rows that only moved along with it none; a child renamed on
 * its own keeps its line. Not a rename: a row that ended parked, a pending upload moved aside under a keep-both name, a
 * namespace root moved aside or a row moved into or out of a namespace (the trash, the backups), and a twin whose decoration
 * came or went while its cloud path stayed. An unchanged re-delivery moves nothing, so it says nothing.
 */
internal class RemoteRenames(
    val renames: List<Rename>,
    // The view paths these renames account for (both ends and any parked step), whose `changed` lines they replace.
    val paths: Set<String>,
) {
    class Rename(
        val from: String,
        val to: String,
        val folder: Boolean,
    )

    // Where a row that moved during the pass was before it, the paths it passed through (the `from` of each of its moves), and
    // whether its last move (or its folder's) was the allocator's own parking step (RemoteMerge.Move.parked).
    private class Trail(
        val origin: String,
        val via: List<String>,
        val parked: Boolean = false,
    )

    companion object {
        private val NONE = RemoteRenames(emptyList(), emptySet())

        /** The renames [moves] (in the order the pass applied them) amount to; [db] holds the merged rows. */
        fun of(
            moves: List<RemoteMerge.Move>,
            db: StateDatabase,
        ): RemoteRenames {
            if (moves.isEmpty()) return NONE
            val at = followed(moves).filter { (path, trail) -> path != trail.origin }
            if (at.isEmpty()) return NONE
            val rows = db.getEntriesByPaths(at.keys + at.values.flatMap { it.via + it.origin })
            val roots =
                db.getEntriesByRemoteIds(listOf(TrashNamespace.ROOT_ID, BackupsNamespace.ROOT_ID)).values.map { it.path } +
                    at.filter { PlacedNamespace.isRootId(rows[it.key]?.remoteId) }.values.map { it.origin }
            val candidates =
                at.mapNotNull { (path, trail) ->
                    val row = rows[path] ?: return@mapNotNull null
                    if (row.remoteId == null || PlacedNamespace.isRootId(row.remoteId) || trail.parked) return@mapNotNull null
                    if (roots.any { covers(it, path) || covers(it, trail.origin) } || sameCloudPath(trail.origin, row)) return@mapNotNull null
                    Rename(trail.origin, path, row.isFolder) to (listOf(path, trail.origin) + trail.via).filter { it == path || it !in rows }
                }
            val byTo = candidates.associate { it.first.to to it.first }
            return RemoteRenames(
                renames = candidates.map { it.first }.filterNot { explainedByParent(it, byTo) }.sortedBy { it.to },
                paths = candidates.flatMapTo(HashSet()) { it.second },
            )
        }

        // Each moved row's trail, keyed by where it is now. A folder's move takes the trails below it along; a row with no trail
        // of its own that moves out of a moved folder starts from the folder's origin.
        private fun followed(moves: List<RemoteMerge.Move>): Map<String, Trail> {
            val at = TreeMap<String, Trail>()
            for (move in moves) {
                if (move.from == move.to) continue
                val below = at.subMap("${move.from}/", true, "${move.from}0", false)
                val carried = below.map { (path, trail) -> move.to + path.removePrefix(move.from) to Trail(trail.origin, trail.via, move.parked) }
                below.clear()
                val own = at.remove(move.from) ?: originOf(at, move.from)
                at[move.to] = Trail(own.origin, own.via + move.from, move.parked)
                for ((path, trail) in carried) at[path] = trail
            }
            return at
        }

        private fun originOf(
            at: Map<String, Trail>,
            path: String,
        ): Trail {
            var parent = path.substringBeforeLast('/', "")
            while (parent.isNotEmpty()) {
                at[parent]?.let { return Trail(it.origin + path.removePrefix(parent), emptyList()) }
                parent = parent.substringBeforeLast('/', "")
            }
            return Trail(path, emptyList())
        }

        // A row that only followed a renamed folder above it: the folder's line says it.
        private fun explainedByParent(
            rename: Rename,
            byTo: Map<String, Rename>,
        ): Boolean {
            var parent = rename.to.substringBeforeLast('/', "")
            while (parent.isNotEmpty()) {
                val folder = byTo[parent]
                if (folder != null && folder.folder && rename.from == folder.from + rename.to.removePrefix(parent)) return true
                parent = parent.substringBeforeLast('/', "")
            }
            return false
        }

        // The cloud path did not change: a twin's decoration came or went (archive#403), or only the Unicode form differs.
        private fun sameCloudPath(
            origin: String,
            row: SyncEntry,
        ): Boolean {
            val local = PathNormalizer.nfc(origin).split('/')
            val cloud = PathNormalizer.nfc(row.remotePath ?: row.path).split('/')
            return local.size == cloud.size && local.indices.all { local[it] == cloud[it] || DuplicateNames.isDecorationOf(local[it], cloud[it]) }
        }

        private fun covers(
            prefix: String,
            path: String,
        ): Boolean = path == prefix || path.startsWith("$prefix/")
    }
}

/**
 * The `remote_change` lines of one enumeration and its `file_summary`: a rename first, as one INFO line and one
 * `state=renamed` event, then `deleted` for a reaped path and `changed` for every other path the pass changed in the view, the
 * paths a rename accounts for left out. One bound for all lines of the pass ([FileEventTally.mayLogRemoteChange]).
 */
internal fun logRemoteChanges(
    changedPaths: Set<String>,
    reapedPaths: Set<String>,
    renames: RemoteRenames,
    log: Logger,
) {
    val tally = FileEventTally()
    for (rename in renames.renames) {
        if (!tally.mayLogRemoteChange()) {
            tally.record(FileEvents.Phase.REMOTE_CHANGE, null, null, null)
            continue
        }
        val kind = if (rename.folder) "folder" else "file"
        log.info("rename seen in the cloud: {} {} -> {}", kind, LogPath.of(rename.from), LogPath.of(rename.to))
        log.debug("rename seen in the cloud: {} {} -> {}", kind, CachePaths.forLog(rename.from), CachePaths.forLog(rename.to))
        FileEvents.event(FileEvents.Phase.REMOTE_CHANGE, rename.to, tally = tally, extra = listOf("state" to "renamed", "from" to rename.from, "kind" to kind))
    }
    for (path in changedPaths) {
        val deleted = path in reapedPaths
        if (!deleted && path in renames.paths) continue
        if (tally.mayLogRemoteChange()) {
            FileEvents.event(FileEvents.Phase.REMOTE_CHANGE, path, tally = tally, extra = listOf("state" to if (deleted) "deleted" else "changed"))
        } else {
            tally.record(FileEvents.Phase.REMOTE_CHANGE, null, null, null)
        }
    }
    FileEvents.summary("mount-enumeration", tally)
}

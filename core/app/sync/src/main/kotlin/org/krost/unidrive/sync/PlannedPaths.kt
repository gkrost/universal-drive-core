package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry

/** The plan was made before the merge moved rows. A delete runs where the row is now ([deleted]: planned path to id); the upload of an edit waits for the next scan; and
 * a conflict at a path in [left] compared the new item with the file of the one that went away, so it is dropped: the new item comes as if nothing had been there. */
internal fun StateDatabase.followRows(
    plan: List<SyncAction>,
    moves: PlannedMoves,
    delivered: Map<String, CloudItem>,
    skip: (SyncEntry) -> Boolean,
): List<SyncAction> {
    val (deleted, left, goneWithFolder) = Triple(moves.deleted, moves.left, moves.goneWithFolder)
    val uploads = plan.filterIsInstance<SyncAction.Upload>().filter { it.remoteId != null }.associateBy { it.remoteId }
    val rows = getEntriesByRemoteIds(deleted.values + uploads.keys.filterNotNull() + goneWithFolder)
    val followed =
        plan.mapNotNull { action ->
            val id = if (action is SyncAction.Upload) action.remoteId?.takeIf { it in rows } else deleted[action.path]
            val row = id?.let { rows[it] }
            when (action) {
                is SyncAction.Upload -> action.takeIf { row == null || (row.path == action.path && id !in goneWithFolder) }
                is SyncAction.DeleteLocal -> if (id == null) action else row?.let { action.copy(path = it.path, remoteId = id) }
                is SyncAction.RemoveEntry -> if (id == null) action else row?.let { action.copy(path = it.path) }
                is SyncAction.UpdatePlaceholder -> action.takeIf { it.path !in left }
                is SyncAction.Conflict -> if (action.remoteItem?.deleted != true) action.takeIf { it.path !in left } else if (id == null) action else row?.let { action.copy(path = it.path) }
                else -> action
            }
        }
    val planned = followed.mapTo(HashSet()) { it.path }
    val withoutEdit = goneWithFolder.filter { it !in uploads }
    val gone = withoutEdit.mapNotNull { rows[it] }.filter { it.path !in planned && !skip(it) }.map { SyncAction.DeleteLocal(it.path, remoteId = it.remoteId) }
    return if (gone.isEmpty() && left.isEmpty()) followed else sortReconcileActions(followed + gone + arriving(followed, left, delivered, skip))
}

private fun StateDatabase.arriving(
    plan: List<SyncAction>,
    left: Set<String>,
    delivered: Map<String, CloudItem>,
    skip: (SyncEntry) -> Boolean,
): List<SyncAction> {
    val fetched = plan.filter { it is SyncAction.DownloadContent || it is SyncAction.CreatePlaceholder }.mapTo(HashSet()) { it.path }
    val moved = plan.filterIsInstance<SyncAction.MoveLocal>().mapTo(HashSet()) { it.path }
    return left.filter { it !in fetched }.mapNotNull { path ->
        val item = delivered[path]?.takeIf { !it.deleted } ?: return@mapNotNull null
        val row = getEntry(path)?.takeIf { it.remoteId == item.id && !skip(it) } ?: return@mapNotNull null
        when {
            item.isFolder -> SyncAction.CreatePlaceholder(path, item, shouldHydrate = false).takeIf { path !in moved }
            else -> SyncAction.DownloadContent(path, item).takeIf { !row.isHydrated }
        }
    }
}

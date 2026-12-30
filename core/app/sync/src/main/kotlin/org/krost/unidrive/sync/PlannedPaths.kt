package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncAction

/** The plan was made before the merge moved rows. A delete runs where the row is now ([deleted]: planned path to id); the upload of an edit waits for the next scan; and
 * a conflict at a path in [left] compared the new item with the file of the one that went away, so it is dropped: the new item's own row brings it. */
internal fun StateDatabase.followRows(
    plan: List<SyncAction>,
    deleted: Map<String, String>,
    left: Set<String>,
): List<SyncAction> {
    val rows = getEntriesByRemoteIds(deleted.values + plan.mapNotNull { (it as? SyncAction.Upload)?.remoteId })
    return plan.mapNotNull { action ->
        val id = if (action is SyncAction.Upload) action.remoteId?.takeIf { it in rows } else deleted[action.path]
        val row = id?.let { rows[it] }
        when (action) {
            is SyncAction.Upload -> action.takeIf { row == null || row.path == action.path }
            is SyncAction.DeleteLocal -> if (id == null) action else row?.let { action.copy(path = it.path, remoteId = id) }
            is SyncAction.RemoveEntry -> if (id == null) action else row?.let { action.copy(path = it.path) }
            is SyncAction.Conflict -> if (action.remoteItem?.deleted != true) action.takeIf { it.path !in left } else if (id == null) action else row?.let { action.copy(path = it.path) }
            else -> action
        }
    }
}

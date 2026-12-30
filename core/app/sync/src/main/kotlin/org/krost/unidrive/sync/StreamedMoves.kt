package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry

/**
 * A tracked item the cloud renamed and edited is planned by its streamed slice as a move and a download of the new
 * content at the new name, as the buffered gather plans it. The move runs in Pass 1, after the gather: a download
 * streamed now would land first, and the move would find its destination taken. A download to a name a move of the
 * same slice fills, or to a name below a folder such a move fills (the folder's move carries its children), is left
 * for Pass 2, which runs after the moves. [movedFolders] carries the folder moves' targets over to the gather's later
 * slices (#1758): a new file below one may come pages after the rename.
 */
internal fun streamableNow(
    safeNow: List<SyncAction>,
    movedFolders: MutableSet<String>,
): List<SyncAction> {
    val moves = safeNow.filterIsInstance<SyncAction.MoveLocal>()
    moves.filter { it.remoteItem.isFolder }.mapTo(movedFolders) { it.path }
    val moveTargets = moves.mapTo(HashSet()) { it.path }
    if (moveTargets.isEmpty() && movedFolders.isEmpty()) return safeNow
    return safeNow.filterNot { it is SyncAction.DownloadContent && (fillsOrBelow(it.path, moveTargets) || fillsOrBelow(it.path, movedFolders)) }
}

private fun fillsOrBelow(
    path: String,
    targets: Set<String>,
): Boolean {
    if (path in targets) return true
    var parent = path.substringBeforeLast('/', "")
    while (parent.isNotEmpty()) {
        if (parent in targets) return true
        parent = parent.substringBeforeLast('/', "")
    }
    return false
}

/**
 * The streamed actions joined with scan-end's, as the buffered gather would plan them. Pages that each carried the
 * renamed item planned its move and its download once per page, while the buffered gather plans the newest version
 * once: only the last move of a pair of names and the last download of a name are kept (pages arrive in order). A
 * delete planned at the old name of a move is dropped, as the buffered rename detection drops it: it addresses the item
 * that now lives at the new name.
 */
internal fun asBufferedPlan(actions: List<SyncAction>): MutableList<SyncAction> {
    val moves = actions.filterIsInstance<SyncAction.MoveLocal>()
    if (moves.isEmpty()) return actions.toMutableList()
    val movedFrom = moves.mapTo(HashSet()) { it.fromPath }
    val lastMove = moves.associateBy { it.fromPath to it.path }
    val lastDownload = actions.filterIsInstance<SyncAction.DownloadContent>().associateBy { it.path }
    return actions.filterTo(ArrayList()) { action ->
        when (action) {
            is SyncAction.MoveLocal -> lastMove[action.fromPath to action.path] === action
            is SyncAction.DownloadContent -> lastDownload[action.path] === action
            is SyncAction.DeleteRemote, is SyncAction.DeleteLocal -> action.path !in movedFrom
            else -> true
        }
    }
}

/**
 * The old names a streamed move carries away with a local edit not yet uploaded, while the cloud changed the content
 * too. The slice planned a conflict at the new name for each, as the buffered gather does, so scan-end must not plan
 * the edit's upload at the old name as a local-only change: after the move there is no file there to upload.
 * Scan-end also keeps such a move's download as the content it fetches after the move, instead of pairing it again.
 */
internal fun movedAwayWithLocalEdit(
    streamed: List<SyncAction>,
    fullLocal: Map<String, ChangeState>,
    entryByRemoteId: Map<String, SyncEntry>,
    contentChanged: (CloudItem, SyncEntry) -> Boolean,
): Set<String> =
    streamed.mapNotNullTo(HashSet()) { action ->
        val move = action as? SyncAction.MoveLocal
        val entry = move?.let { entryByRemoteId[it.remoteItem.id] }?.takeIf { it.path == move.fromPath }
        move?.fromPath?.takeIf { entry != null && fullLocal[it] == ChangeState.MODIFIED && contentChanged(move.remoteItem, entry) }
    }

package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry

/**
 * #1835: what a plan must not do where a folder here stands for a cloud folder of another name.
 *  - A new file is not sent to a cloud path that a row or an action elsewhere stands for: it would replace that item. It waits.
 *  - Nothing is sent from a folder that waits ([FolderPairing.leavesOut]).
 *  - A file moved into the folder that waits is not deleted in the cloud, nor is a folder it was in: here it still exists.
 *  - A cloud folder is not deleted with its folder here while it holds an item whose row is elsewhere here.
 */
internal fun keepFolderPairsApart(
    actions: MutableList<SyncAction>,
    pairs: FolderPairs,
    pairing: FolderPairing?,
    entryByPath: Map<String, SyncEntry>,
    refusal: (String) -> SyncAction,
) {
    if (pairs.isEmpty && pairing?.leavesAnythingOut != true) return

    fun leftOut(action: SyncAction) =
        (action is SyncAction.Upload && action.remoteId == null || action is SyncAction.CreateRemoteFolder) && pairing?.leavesOut(action.path) == true

    val claimed = entryByPath.keys + actions.map { it.path }

    fun wouldReplace(action: SyncAction): Boolean {
        if (action !is SyncAction.Upload || action.remoteId != null) return false
        val target = action.remoteTarget ?: action.path
        if (pairs.rowElsewhere(target).let { it != null && it != action.path }) return true
        return pairs.toLocal(target).let { it != action.path && it in claimed }
    }

    fun stillNeeded(row: SyncEntry) = row.isFolder && pairs.holdsForeign(row.remotePath ?: row.path, row.path) || pairing?.movedToWaiting(row) == true

    actions.removeAll(::leftOut)
    actions.replaceAll { if (wouldReplace(it)) refusal(it.path) else it }
    // With each delete that stays out, the deletes of the folders above it: the cloud deletes a folder with all it holds.
    val kept = actions.filter { it is SyncAction.DeleteRemote && entryByPath[it.path]?.let(::stillNeeded) == true }.flatMapTo(HashSet()) { ancestors(it.path) + it.path }
    if (kept.isNotEmpty()) actions.removeAll { it is SyncAction.DeleteRemote && it.path in kept }
}

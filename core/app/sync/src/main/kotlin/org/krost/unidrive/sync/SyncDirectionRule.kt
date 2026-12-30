package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.SyncAction

/** Whether a pass in this direction applies [action]: the one rule for the plan and for the transfers streamed before there is one (#1770). */
internal fun SyncDirection.applies(
    action: SyncAction,
    propagateDeletes: Boolean,
): Boolean =
    when (this) {
        SyncDirection.BIDIRECTIONAL -> true
        SyncDirection.UPLOAD ->
            when (action) {
                is SyncAction.Upload, is SyncAction.CreateRemoteFolder, is SyncAction.MoveRemote, is SyncAction.Conflict, is SyncAction.RemoveEntry -> true
                // UD-737: an upload-only pass only adds to the cloud, unless --propagate-deletes is set.
                is SyncAction.DeleteRemote -> propagateDeletes
                else -> false
            }
        SyncDirection.DOWNLOAD ->
            when (action) {
                is SyncAction.CreatePlaceholder, is SyncAction.UpdatePlaceholder, is SyncAction.DownloadContent,
                is SyncAction.DeleteLocal, is SyncAction.MoveLocal, is SyncAction.Conflict, is SyncAction.RemoveEntry,
                -> true
                else -> false
            }
    }

/** #1777: a one-way pass settles [conflict] only when that changes nothing on the side it leaves alone. */
internal fun SyncDirection.settles(
    conflict: SyncAction.Conflict,
    cloudWins: Boolean,
): Boolean {
    val item = conflict.remoteItem ?: return true
    if (this == SyncDirection.BIDIRECTIONAL) return true
    val changesLocal = if (conflict.policy == ConflictPolicy.KEEP_BOTH) !item.deleted else cloudWins
    return changesLocal == (this == SyncDirection.DOWNLOAD)
}

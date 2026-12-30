package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

/** #1777: conflicts a one-way pass leaves alone. The row of each says so, and every later pass plans the conflict again from it. */
internal class WaitingConflicts(
    private val db: StateDatabase,
    private val conflictLog: ConflictLog?,
    private val direction: SyncDirection,
    private val rowOf: (CloudItem, String) -> SyncEntry,
    private val warn: (String) -> Unit,
) {
    private val left = AtomicInteger()

    fun addTo(counts: Map<String, Int>): Map<String, Int> = left.get().let { if (it == 0) counts else counts + (COUNT to it) }

    /** What this pass does of its [plan], of which the direction dropped a part already: the conflicts it may not settle wait. */
    fun leaveFrom(
        plan: List<SyncAction>,
        kept: List<SyncAction>,
        delivered: Map<String, CloudItem>,
        settles: (SyncAction.Conflict) -> Boolean,
        refresh: Boolean,
        dryRun: Boolean,
    ): List<SyncAction> {
        left.set(0)
        if (direction == SyncDirection.BIDIRECTIONAL && !refresh && plan.size == kept.size) return kept
        val waiting = kept.filterIsInstance<SyncAction.Conflict>().filterNot(settles)
        val now = if (waiting.isEmpty()) kept else kept - waiting.toSet()
        val done = if (refresh) now.filterNotTo(HashSet()) { it is SyncAction.Conflict } else now.toHashSet()
        lastEntries(waiting) // reads the log before the write transaction, not in it
        db.batch {
            for (action in plan) if (action !in done) rememberDelete(action, delivered)
            leave(waiting, dryRun)
        }
        return now
    }

    fun leave(
        conflicts: List<SyncAction.Conflict>,
        dryRun: Boolean = false,
    ) {
        if (conflicts.isEmpty()) return
        left.addAndGet(conflicts.count { it.localState != ChangeState.DELETED })
        val reported = lastEntries(conflicts)
        for (conflict in conflicts) {
            val item = checkNotNull(conflict.remoteItem)
            if (item.deleted) rememberDelete(conflict, emptyMap()) else markWaiting(conflict.path, item)
            if (isReported(conflict, reported[conflict.path])) continue
            if (!dryRun) conflictLog?.record(conflict.path, conflict.localState.name, conflict.remoteState.name, WAITING, loserFile = null)
            warn(textFor(conflict, item))
        }
    }

    private fun lastEntries(conflicts: List<SyncAction.Conflict>) = conflictLog?.latest(conflicts.map { it.path }).orEmpty()

    fun rememberDelete(
        action: SyncAction,
        delivered: Map<String, CloudItem>,
    ) {
        db.rememberDelete(action, delivered)
    }

    // The merge has marked a file already, unless the conflict came up later, from a write the provider refused.
    private fun markWaiting(
        path: String,
        item: CloudItem,
    ) {
        val row = db.getEntry(path)
        if (item.isFolder) {
            if (row != null) db.setPendingLocal(path, PendingLocal.untried(PendingLocal.MKDIR))
        } else if (row == null || row.isHydrated) {
            val synced = row?.takeIf { it.remoteId != null }
            db.upsertEntry(rowOf(item, path).copy(localMtime = synced?.localMtime, localSize = synced?.localSize, isPinned = row?.isPinned == true, lastSynced = synced?.lastSynced ?: Instant.EPOCH))
        }
    }

    private fun isReported(
        conflict: SyncAction.Conflict,
        last: ConflictLog.Entry?,
    ): Boolean =
        last?.policy == WAITING &&
            (conflict.remoteState == ChangeState.UNCHANGED || (conflict.remoteState == ChangeState.DELETED && last.remoteState == ChangeState.DELETED.name))

    private fun textFor(
        conflict: SyncAction.Conflict,
        item: CloudItem,
    ): String {
        val upload = direction == SyncDirection.UPLOAD
        val what =
            when {
                conflict.localState == ChangeState.DELETED -> "deleted here and changed in the cloud"
                item.deleted -> "changed here and deleted in the cloud"
                else -> "changed here and in the cloud"
            }
        val wayOut =
            when {
                conflict.localState == ChangeState.DELETED -> "To drop the cloud's version, delete it there as well."
                upload && item.deleted -> "To send this computer's version, save the file again."
                upload -> "To keep only this computer's version, delete the file in the cloud."
                else -> "To drop this computer's version, delete the file here."
            }
        return "${conflict.path} was $what, so this ${if (upload) "upload" else "download"}-only sync leaves both sides as they are. Run a normal sync to settle it. $wayOut"
    }

    companion object {
        const val WAITING = "WAITING"
        private const val COUNT = "waiting"
    }
}

/** A delete is delivered once. Another item may have taken the path, and its row must not get the mark. Returns the id of the row that has it. */
internal fun StateDatabase.rememberDelete(
    action: SyncAction,
    delivered: Map<String, CloudItem>,
): String? {
    when (action) {
        is SyncAction.Conflict, is SyncAction.CreateRemoteFolder, is SyncAction.DeleteLocal, is SyncAction.RemoveEntry -> Unit
        else -> return null
    }
    val own = (action as? SyncAction.DeleteLocal)?.remoteId?.takeIf { it.isNotEmpty() }?.let(::getEntryByRemoteId)
    val row = (own ?: getEntry(action.path))?.takeIf { it.remoteId != null } ?: return null
    val item = (action as? SyncAction.Conflict)?.remoteItem ?: delivered[row.remotePath ?: row.path] ?: delivered[action.path] ?: return null
    if (!item.deleted || isTombstoneOfOtherItem(item, row)) return null
    // last_writer_wins compares this time again when the conflict is settled.
    if (action is SyncAction.Conflict && item.modified != null) upsertEntry(row.copy(remoteModified = item.modified))
    oweDelete(row)
    return row.remoteId
}

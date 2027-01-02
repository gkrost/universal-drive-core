package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry

fun interface LandedIds {
    fun landedIdAt(path: String): String?

    fun noteTaken(
        path: String,
        item: CloudItem?,
        row: SyncEntry?,
    ) = Unit
}

/**
 * Splits per-page reconcile verdicts into safe-now (additive) actions and deferred (deletion-bearing) actions.
 * Deferred entries are keyed by path so a later page supersedes an earlier verdict as a whole.
 * Single-threaded: one streaming gather coroutine calls [classify] page by page, then [drainDeferred].
 */
internal class StreamingReconcileBuffer : LandedIds {
    private val deleteLocalClass = SyncAction.DeleteLocal::class.java.simpleName
    private val deferred = LinkedHashMap<String, MutableMap<String, SyncAction>>()
    private val safePaths = mutableSetOf<String>()

    // Tracks remote id of last safe-now remote delivery (not local Upload, so modify-vs-delete is preserved).
    private val remoteContentIds = mutableMapOf<String, String>()

    // Path -> cloud item id now there where the row belongs to another item; "" where a local move leaves.
    val taken = HashMap<String, String>()

    override fun noteTaken(
        path: String,
        item: CloudItem?,
        row: SyncEntry?,
    ) {
        if (item == null || item.deleted || row?.remoteId == null) return
        if (row.remoteId != item.id || row.isFolder != item.isFolder) taken[path] = item.id
    }

    fun classify(actions: List<SyncAction>): List<SyncAction> {
        val safeNow = mutableListOf<SyncAction>()
        val replacedPaths = HashSet<String>()
        for (action in actions) {
            if (isDeferred(action)) {
                // Supersede an earlier page's verdict for this path as a whole, keeping this call's actions together.
                if (replacedPaths.add(action.path)) deferred.remove(action.path)
                deferred.getOrPut(action.path) { LinkedHashMap() }[action::class.java.simpleName] = action
            } else {
                safeNow.add(action)
                safePaths.add(action.path)
                recordLanded(action)
            }
        }
        return safeNow
    }

    fun drainDeferred(): List<SyncAction> {
        // Drop deferred deletes superseded by a recreate under a different remote id at the same path.
        val out = deferred.values.flatMap { it.values }.filterNot { droppedAsRecreate(it) }
        deferred.clear()
        return out
    }

    override fun landedIdAt(path: String): String? = remoteContentIds[path]

    fun forgetLanded(
        path: String,
        id: String,
    ) {
        if (remoteContentIds[path] == id) remoteContentIds.remove(path)
    }

    fun forgetDeferred(
        path: String,
        id: String,
    ) {
        val atPath = deferred[path] ?: return
        atPath.values.removeIf { it is SyncAction.Conflict && it.remoteItem?.id == id }
        if (atPath.isEmpty()) deferred.remove(path)
    }

    fun forgetPlansAt(path: String) {
        remoteContentIds.remove(path)
        deferred.remove(path)
        taken.remove(path)
    }

    fun touchedPaths(): Set<String> = safePaths + deferred.filterValues { it.isNotEmpty() }.keys

    // Cancel an older buffered DeleteLocal (same id, or empty id as Dropbox sends) when a live delivery lands.
    private fun recordLanded(action: SyncAction) {
        val landed = landedRemoteId(action) ?: return
        remoteContentIds[action.path] = landed
        val atPath = deferred[action.path] ?: return
        val pending = atPath[deleteLocalClass] as? SyncAction.DeleteLocal
        if (pending != null && (pending.remoteId.isNullOrEmpty() || pending.remoteId == landed)) atPath.remove(deleteLocalClass)
    }

    // DeleteLocal counts as a recreate only when its tombstone id differs from the landed id.
    private fun droppedAsRecreate(action: SyncAction): Boolean {
        val landedId = remoteContentIds[action.path] ?: taken[action.path]?.takeIf { it.isNotEmpty() && action is SyncAction.DeleteLocal } ?: return false
        val delete = action as? SyncAction.DeleteLocal ?: return true
        val tombstoneId = delete.remoteId?.takeIf { it.isNotEmpty() } ?: return false
        return tombstoneId != landedId
    }

    companion object {
        // Conflict is deferred only when one side is DELETED; MODIFIED+MODIFIED is safe per page.
        fun isDeferred(action: SyncAction): Boolean =
            when (action) {
                is SyncAction.DeleteLocal -> true
                is SyncAction.DeleteRemote -> true
                is SyncAction.RemoveEntry -> true
                is SyncAction.Conflict ->
                    action.localState == ChangeState.DELETED ||
                        action.remoteState == ChangeState.DELETED
                else -> false
            }

        // Null for local pushes so they cannot suppress a genuine remote delete.
        fun landedRemoteId(action: SyncAction): String? =
            when (action) {
                is SyncAction.DownloadContent -> action.remoteItem.id
                is SyncAction.CreatePlaceholder -> action.remoteItem.id
                is SyncAction.UpdatePlaceholder -> action.remoteItem.id
                is SyncAction.TouchMetadata -> action.remoteItem.id
                is SyncAction.MoveLocal -> action.remoteItem.id
                else -> null
            }
    }
}

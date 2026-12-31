package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.SyncAction

// Takes back what the pages planned under a name whose item got another key once every page was in (a twin's decorated name).
// A name no item of the delta has any more belongs to one the delta does not mention: scan-end plans its local change.
internal fun dropPlansOfRekeyed(
    plans: MutableList<SyncAction>,
    before: Map<String, CloudItem>,
    now: Map<String, CloudItem>,
    toLocal: (String) -> String,
    buffer: StreamingReconcileBuffer,
    executedPaths: MutableSet<String>,
    takeBack: (path: String, id: String) -> Boolean,
) {
    val tops = HashMap<String, String>() // an alias (archive#115) maps the top folder, and asking for it reads the disk

    fun local(key: String): String {
        val end = key.indexOf('/', 1).let { if (it < 0) key.length else it }
        return tops.getOrPut(key.substring(0, end)) { toLocal(key.substring(0, end)) } + key.substring(end)
    }
    val holders = now.entries.associate { (key, item) -> local(key) to item.id }
    val left = before.keys.mapTo(HashSet(), ::local).apply { removeAll(holders.keys) }
    left.forEach(buffer::forgetPlansAt)
    for ((key, item) in now) if (item.deleted && before[key]?.deleted == false) buffer.forgetPlansAt(local(key))
    val dropped = plans.filter { action -> action.path in left || landedOrConflictingId(action)?.let { id -> holders[action.path].let { it != null && it != id } } == true }
    plans.removeAll(dropped.toSet())
    // Such a download ended before the twin's folder was known to be one: its copy lies in the other folder, where the right file may still have to go.
    for (done in dropped.filterIsInstance<SyncAction.DownloadContent>()) {
        if (done.path in executedPaths && takeBack(done.path, done.remoteItem.id)) executedPaths.remove(done.path)
    }
}

private fun landedOrConflictingId(action: SyncAction): String? = StreamingReconcileBuffer.landedRemoteId(action) ?: (action as? SyncAction.Conflict)?.remoteItem?.id

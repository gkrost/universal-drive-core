package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.Transfers
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Path
import java.time.Instant

// #1207: an upload that landed when the process died before its row. The next listing shows a file new on both sides; where a
// comparison proves equal bytes, only the row is written. It may read the file and ask the provider: never inside a batch.
internal class LandedUploads(
    private val db: StateDatabase,
    private val localPathOf: (String) -> Path,
    private val holdsLocalBytes: suspend (CloudItem, Path) -> Boolean,
    private val write: suspend (SyncEntry) -> Unit,
) {
    fun mayBe(conflict: SyncAction.Conflict): Boolean = candidateStats(conflict) != null

    suspend fun adopt(conflict: SyncAction.Conflict): Boolean {
        val before = candidateStats(conflict) ?: return false
        val item = checkNotNull(conflict.remoteItem)
        val local = localPathOf(conflict.path)
        if (!holdsLocalBytes(item, local) || Transfers.statBeforeUpload(local) != before) return false
        // The stats of the compared bytes: a later edit differs from them.
        val row = db.getEntry(conflict.path)?.takeIf { it.remoteId == item.id } ?: return false
        write(row.copy(isHydrated = true, localMtime = before.first, localSize = before.second, localHash = null, lastSynced = Instant.now()))
        return true
    }

    // The cloud side is NEW only where the row had no cloud id and no cloud hash (Reconciler).
    private fun candidateStats(conflict: SyncAction.Conflict): Pair<Long, Long>? {
        val item = conflict.remoteItem?.takeUnless { it.isFolder || it.deleted } ?: return null
        if (conflict.remoteState != ChangeState.NEW || conflict.localState == ChangeState.DELETED) return null
        return Transfers.statBeforeUpload(localPathOf(conflict.path))?.takeIf { it.second == item.size }
    }
}

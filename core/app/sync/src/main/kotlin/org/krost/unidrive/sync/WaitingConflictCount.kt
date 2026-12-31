package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/** #1777: counts the files of a mirror that were changed here and in the cloud and wait for a normal sync, by the scan's own test. A null [syncRoot] (a mount) has none. */
class WaitingConflictCount(
    db: StateDatabase,
    private val syncRoot: Path?,
    private val holdsBytes: (Path, BasicFileAttributes, SyncEntry) -> Boolean = ::holdsUserBytes,
) {
    private val deletedInCloud = if (syncRoot == null) emptySet() else db.pendingLocalMarks().filter { (_, mark) -> PendingLocal.base(mark) == PendingLocal.DELETE }.mapTo(HashSet()) { (row, _) -> row.path }

    var count = 0
        private set

    fun add(row: SyncEntry): Boolean {
        val file = syncRoot?.takeIf { mayWait(row) }?.let { safeResolveLocalOrNull(it, row.path) }?.takeIf(Files::exists) ?: return false
        val waits =
            try {
                val attrs = Files.readAttributes(file, BasicFileAttributes::class.java)
                attrs.isRegularFile && if (row.isHydrated) differsFromBaseline(attrs, row) else {
                    // holdsUserBytes is false for a file that is as recorded, and may read all of it to say so.
                    (row.localSize == 0L || differsFromBaseline(attrs, row)) && holdsBytes(file, attrs, row)
                }
            } catch (_: IOException) {
                false
            }
        if (waits) count++
        return waits
    }

    private fun mayWait(row: SyncEntry): Boolean = !row.isFolder && row.remoteId != null && (!row.isHydrated || row.path in deletedInCloud)
}

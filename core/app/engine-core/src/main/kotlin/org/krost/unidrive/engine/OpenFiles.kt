package org.krost.unidrive.engine

import org.krost.unidrive.sync.StateDatabase

/** #1767: the copy of a file that is gone from the cloud: nothing has it open, it was set aside with its row gone, or both must stay as they are. */
enum class OpenCopy { NOT_OPEN, SET_ASIDE, HELD }

// #1767: the files open here before a merge. One whose name went to another item, or that moved into the trash, has no tombstone.
internal class OpenFiles(
    private val db: StateDatabase,
    private val guards: RemoteEnumeration.ReapGuards,
) {
    private val before = guards.openPaths().mapNotNull(db::getEntry).filter { !it.isFolder && it.remoteId != null }

    fun setAsideAfterMerge() {
        for (row in before) if (db.getEntry(row.path)?.remoteId != row.remoteId) guards.setOpenCopyAside(row)
    }
}

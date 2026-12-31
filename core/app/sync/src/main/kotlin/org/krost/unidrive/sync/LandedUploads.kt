package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.Transfers
import org.krost.unidrive.io.WindowsFileIdentity
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.FileTime
import java.time.Instant

// #1207: an upload that landed when the process died before its row. The next listing shows a file new on both sides; where a
// comparison proves equal bytes, only the row is written. It may read the file and ask the provider: never inside a batch.
internal class LandedUploads(
    private val db: StateDatabase,
    private val localPathOf: (String) -> Path,
    private val holdsLocalBytes: suspend (CloudItem, Path) -> Boolean,
    private val write: suspend (SyncEntry) -> Unit,
) {
    // The cloud side is NEW only where the row had no cloud id and no cloud hash (Reconciler).
    fun mayBe(conflict: SyncAction.Conflict): Boolean {
        val item = conflict.remoteItem?.takeUnless { it.isFolder || it.deleted } ?: return false
        if (conflict.remoteState != ChangeState.NEW || conflict.localState == ChangeState.DELETED) return false
        return Transfers.statBeforeUpload(localPathOf(conflict.path))?.second == item.size
    }

    suspend fun adopt(conflict: SyncAction.Conflict): Boolean {
        if (!mayBe(conflict)) return false
        val item = checkNotNull(conflict.remoteItem)
        val local = localPathOf(conflict.path)
        val before = FileStamp.of(local)?.takeIf { it.size == item.size } ?: return false
        if (!holdsLocalBytes(item, local) || FileStamp.of(local) != before) return false
        val row = db.getEntry(conflict.path)?.takeIf { it.remoteId == item.id } ?: return false
        write(row.copy(isHydrated = true, localMtime = before.modified.toMillis(), localSize = before.size, localHash = null, lastSynced = Instant.now()))
        return true
    }

    // Finer than the scan's (mtime in ms, size), which would never see such an edit later. Windows has no change time here: an edit
    // in place that keeps the size and puts the exact time back stays unseen there.
    private data class FileStamp(
        val modified: FileTime,
        val size: Long,
        val key: Any?,
        val changed: Any?,
    ) {
        companion object {
            fun of(path: Path): FileStamp? =
                try {
                    val attrs = Files.readAttributes(path, BasicFileAttributes::class.java)
                    val changed = if ("unix" in path.fileSystem.supportedFileAttributeViews()) Files.getAttribute(path, "unix:ctime") else null
                    FileStamp(attrs.lastModifiedTime(), attrs.size(), attrs.fileKey() ?: WindowsFileIdentity.of(path), changed)
                } catch (_: java.io.IOException) {
                    null
                }
        }
    }
}

package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/** #1801: whether [file] has the stats of its row without content, or is a stub an older `free` left with others: those are recorded, so it is read once. */
internal fun ScanWriteBatch.isRecordedOrStub(
    file: Path,
    attrs: BasicFileAttributes,
    entry: SyncEntry,
): Boolean {
    val mtime = attrs.lastModifiedTime().toMillis()
    val size = attrs.size()
    if (size == entry.localSize && mtime == entry.localMtime) return true
    val hasStats = entry.localMtime != null && entry.localSize != null
    val sizeIsKnown = size > 0L && (size == entry.localSize || size == entry.remoteSize)
    if (!hasStats || !sizeIsKnown || !isAllZero(file.also { release() })) return false
    upsertIfCurrent(entry.path, entry) { it!!.copy(localMtime = mtime, localSize = size) }
    return true
}

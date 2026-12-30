package org.krost.unidrive.sync

import org.krost.unidrive.engine.Transfers
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.Path

// Whether the file at [localPath] sits off the stats its row recorded at scan time: an edit landed
// between the scan and the action about to touch the file. A placeholder artifact (a 0-byte stub,
// a freed placeholder whose zeros a tool's mtime touch survived, a partial download) is not an edit.
internal fun editedSinceScan(
    localPath: Path,
    row: SyncEntry,
    // A caller that already judged these bytes (last-writer-wins) passes the stats it saw.
    // Null uses the row, which is the scan baseline.
    baselineMtime: Long? = null,
    baselineSize: Long? = null,
): Boolean {
    if (looksLikePlaceholder(localPath, row, shorterIsPartialDownload = false)) return false
    val mtime = baselineMtime ?: row.localMtime ?: return false
    val size = baselineSize ?: row.localSize ?: return false
    val stat = Transfers.statBeforeUpload(localPath) ?: return false
    return stat.first != mtime || stat.second != size
}

internal suspend fun holdsUnvouchedBytes(
    localPath: Path,
    row: SyncEntry?,
    remoteSize: Long,
    compareContent: suspend () -> Boolean?,
): Boolean {
    if (!Files.isRegularFile(localPath)) return false
    if (row != null && editedSinceScan(localPath, row)) return true
    return isLocalFileWithoutBaseline(row, localPath, remoteSize, compareContent)
}

enum class UnvouchedBytes {
    EDITED,
    UNPROVEN,
}

/** EDITED: off the row's baseline, or compared and different. UNPROVEN: no baseline, nothing to compare. Null: replaceable. */
suspend fun judgeUnvouchedBytes(
    localPath: Path,
    row: SyncEntry?,
    remoteSize: Long,
    compareContent: suspend () -> Boolean?,
): UnvouchedBytes? {
    if (!holdsUnvouchedBytes(localPath, row, remoteSize, compareContent)) return null
    if (row?.localMtime != null && row.localSize != null) return UnvouchedBytes.EDITED
    val comparable =
        try {
            compareContent() != null
        } catch (_: java.io.IOException) {
            true
        }
    return if (comparable) UnvouchedBytes.EDITED else UnvouchedBytes.UNPROVEN
}

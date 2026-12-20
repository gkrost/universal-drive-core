package org.krost.unidrive.sync.model

// hydration.last_synced's watermark (#1624): the scanner replays a copy at or past it; the untouched one is no edit.
fun SyncEntry.replayWatermark(): Long? {
    val mtime = localMtime ?: return null
    return if (isHydrated && lastSynced.toEpochMilli() > mtime) mtime + 1 else mtime
}

fun SyncEntry.replaysAsEdit(
    copyMtime: Long,
    copySize: Long,
): Boolean {
    val mark = replayWatermark() ?: return false
    return copyMtime >= mark && !(copyMtime == localMtime && copySize == localSize)
}

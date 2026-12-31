package org.krost.unidrive.hydration

import java.nio.file.Files
import java.nio.file.Path

/**
 * The upload's first `uploading` (bytes_done 0), sent when it takes its transfer slot: the wait is over, so a client
 * starts its settle clock here, not at hand-over. Only under a handle; unlike progress lines it is replayed
 * ([HydrationEvent.Uploading.slotStart]).
 */
internal suspend fun announceUploadStart(
    events: StampingEvents,
    path: String,
    handleId: String?,
    cachePath: Path,
) {
    if (handleId == null) return
    val total = runCatching { Files.size(cachePath) }.getOrDefault(0L)
    events.emit(HydrationEvent.Uploading(path, handleId, 0L, total, slotStart = true))
}

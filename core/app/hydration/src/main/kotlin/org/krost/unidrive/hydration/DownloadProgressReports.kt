package org.krost.unidrive.hydration

import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlin.coroutines.coroutineContext

/**
 * While [wait] runs, a `downloading` event for this request every [intervalMs] in which a download of [path] runs.
 * tryEmit: progress never holds up a read. The bytes are the most seen: a retrying provider restarts its staging file,
 * and one request's progress never goes back.
 *
 * A streamed read ([StreamedRead]) also runs [watchStreamedRead] beside the wait, whose [StreamRestartedException]
 * cancels the wait.
 */
internal suspend fun <T> reportingDownloadProgress(
    mount: MountEngine,
    events: StampingEvents,
    intervalMs: Long,
    path: String,
    handleId: String?,
    wait: suspend () -> T,
): T {
    val streamed = handleId?.let { h -> coroutineContext[StreamedRead]?.let { h to it } }
    if (intervalMs <= 0 && streamed == null) return wait()
    return coroutineScope {
        val ticker =
            launch {
                var bytesDone = 0L
                while (intervalMs > 0) {
                    delay(intervalMs)
                    mount.downloadProgress(path)?.let {
                        bytesDone = maxOf(bytesDone, it.bytesDone)
                        events.tryEmit(HydrationEvent.Downloading(path, handleId, bytesDone, it.bytesTotal))
                    }
                }
            }
        val streamer = streamed?.let { (h, read) -> launch { watchStreamedRead(path, h, mount::stagingOf, { p -> mount.downloadProgress(p)?.bytesTotal ?: 0L }, events::tryEmit, read = read) } }
        try {
            wait()
        } finally {
            ticker.cancel()
            streamer?.cancel()
        }
    }
}

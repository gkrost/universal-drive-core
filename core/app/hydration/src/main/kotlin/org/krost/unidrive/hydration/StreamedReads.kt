package org.krost.unidrive.hydration

import kotlinx.coroutines.delay
import java.nio.file.Files
import java.nio.file.Path
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * An async `open_read` with `"stream":true` learns where the download writes while it writes. The coroutine-context mark
 * of such a read: it holds the download it named and its drop count, which [checkUnchanged] compares before completion.
 */
internal class StreamedRead : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<StreamedRead>

    @Volatile private var named: StagedDownload? = null

    @Volatile private var generation = 0L

    // What the client reads was written at [generation] or later.
    internal fun announced(
        staging: StagedDownload,
        generation: Long,
    ) {
        if (named != null) return
        this.generation = generation
        named = staging
    }

    /** Throws [StreamRestartedException] when bytes of the named download were dropped since. */
    fun checkUnchanged(path: String) {
        val staging = named ?: return
        if (staging.generation != generation) throw StreamRestartedException("the download of $path dropped bytes after its staging file was named")
    }
}

/**
 * The download started over after staging bytes were visible: the read ends with `version_changed`, never a silent retry.
 */
internal class StreamRestartedException(
    message: String,
) : RuntimeException(message)

/** A `stream_ready` is sent within this of the file appearing. */
internal const val STREAM_POLL_MS = 25L

/**
 * Sends `stream_ready` for [handleId] once [path]'s download has a staging file, and ends the read with
 * [StreamRestartedException] if it starts over after bytes were visible. Runs until cancelled.
 *
 * A restart is a file shorter than seen, or bytes in another provider file; the provider's final move to the mount's
 * name is not one. A change before any byte was seen resends `stream_ready`. What no poll sees, the drop count catches
 * at completion.
 */
internal suspend fun watchStreamedRead(
    path: String,
    handleId: String,
    stagingOf: (String) -> StagedDownload?,
    totalOf: (String) -> Long,
    emit: (HydrationEvent) -> Boolean,
    pollMs: Long = STREAM_POLL_MS,
    read: StreamedRead = StreamedRead(),
) {
    var announced: Path? = null
    var maxSeen = 0L
    var last: StagedDownload.Snapshot? = null
    while (true) {
        delay(pollMs)
        val staging = stagingOf(path) ?: continue
        val look = staging.snapshot(last).also { last = it }
        val file = look.file ?: continue
        if (announced == null) {
            if (emit(HydrationEvent.StreamReady(path, handleId, file.toString(), totalOf(path)))) {
                announced = file
                maxSeen = look.bytes
                read.announced(staging, look.generation)
            }
            continue
        }
        val moved = file != announced && file != staging.path // the provider's move to the mount's name is no move
        if (look.bytes < maxSeen || (maxSeen > 0 && moved)) throw StreamRestartedException("the download of $path started over after ${maxSeen} bytes were visible")
        if (moved && Files.exists(file) && emit(HydrationEvent.StreamReady(path, handleId, file.toString(), totalOf(path)))) announced = file
        if (file == staging.path) announced = file
        if (look.bytes > maxSeen) maxSeen = look.bytes
    }
}

package org.krost.unidrive.sync

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel

private const val WRITE_POLL_MAX_MS = 10L

private const val WRITE_SLICE_BYTES = 256 * 1024

// Slices heap buffers because the JDK copies the whole remaining range on each write.
// Timeout resets on progress; NonCancellable avoids torn lines on the socket.
internal suspend fun writeAllNonBlocking(
    client: SocketChannel,
    buf: ByteBuffer,
    writeTimeoutNs: Long,
) = withContext(NonCancellable) {
    var deadline = System.nanoTime() + writeTimeoutNs
    var pauseMs = 1L
    val end = buf.limit()
    while (buf.hasRemaining()) {
        buf.limit(nextSliceLimit(buf.position(), end))
        val written = try { client.write(buf) } finally { buf.limit(end) }
        if (written > 0) {
            deadline = System.nanoTime() + writeTimeoutNs
            pauseMs = 1L
            continue
        }
        if (System.nanoTime() > deadline) {
            throw IOException("Write timeout exceeded for IPC client: no progress for ${writeTimeoutNs / 1_000_000L} ms")
        }
        delay(pauseMs)
        pauseMs = minOf(pauseMs * 2, WRITE_POLL_MAX_MS)
    }
}

internal fun nextSliceLimit(
    position: Int,
    end: Int,
): Int = position + minOf(end - position, WRITE_SLICE_BYTES)

package org.krost.unidrive.sync

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel

// The longest pause between two tries of a write whose send buffer is full.
private const val WRITE_POLL_MAX_MS = 10L

private const val WRITE_SLICE_BYTES = 256 * 1024

// Writes all of [buf] in slices: the JDK copies the whole rest of a heap buffer at every write (#1718); 64 KiB slices made a client that
// pauses between its reads wait longer. The write timeout is a deadline on progress: it starts again whenever bytes go out, so a large
// reply read slowly is never cut while it moves, and a peer that takes nothing for the whole timeout fails the write (its connection is
// then dropped). A full send buffer is waited out with delay, not by sleeping: the hydration subscriber writers run on the daemon's event
// loop, which a sleeping write would stall. Not cancellable half way, so a cancelled writer cannot leave a torn line on the connection.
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

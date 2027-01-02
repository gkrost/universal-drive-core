package org.krost.unidrive.sync

import kotlinx.coroutines.delay
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel

internal object IpcRefusalDrain {
    private const val REFUSAL_LINGER_POLL_MS = 10L

    suspend fun untilEofOrDeadline(
        sc: SocketChannel,
        lingerMs: Long,
        cap: Int,
    ) {
        val deadline = System.nanoTime() + lingerMs * 1_000_000L
        val sink = ByteBuffer.allocate(4096)
        var drained = 0
        try {
            while (drained < cap && System.nanoTime() < deadline) {
                sink.clear()
                val n = sc.read(sink)
                if (n < 0) return
                if (n == 0) delay(REFUSAL_LINGER_POLL_MS) else drained += n
            }
        } catch (_: IOException) {
            // A reset ends the wait like an end of stream does.
        }
    }

    // What has already arrived, without waiting (the fallback when too many refusals are lingering).
    fun available(
        sc: SocketChannel,
        cap: Int,
    ) {
        val sink = ByteBuffer.allocate(4096)
        var drained = 0
        while (drained < cap) {
            sink.clear()
            val n = sc.read(sink)
            if (n <= 0) break
            drained += n
        }
    }
}

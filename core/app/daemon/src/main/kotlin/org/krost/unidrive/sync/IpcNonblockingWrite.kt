package org.krost.unidrive.sync

import java.nio.ByteBuffer
import java.nio.channels.SelectionKey
import java.nio.channels.Selector
import java.nio.channels.SocketChannel
import java.util.concurrent.TimeUnit

// Selector-based wait avoids pinning transport threads in sleep-polls when a peer stops reading.
internal fun writeWhileWritable(
    sc: SocketChannel,
    line: ByteBuffer,
    deadline: Long,
) {
    Selector.open().use { selector ->
        sc.register(selector, SelectionKey.OP_WRITE)
        while (line.hasRemaining() && System.nanoTime() < deadline) {
            sc.write(line)
            if (!line.hasRemaining()) break
            val remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
            if (remainingMs <= 0) break
            selector.select(remainingMs)
        }
    }
}

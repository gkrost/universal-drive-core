package org.krost.unidrive.sync

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.ByteChannel
import java.nio.channels.CancelledKeyException
import java.nio.channels.SelectableChannel
import java.nio.channels.SelectionKey
import java.nio.channels.Selector
import java.util.concurrent.TimeUnit

/** What one [IpcLineClient.readLine] came back with. */
sealed interface IpcLineRead {
    /** One whole line, without its newline. */
    data class Line(
        val text: String,
    ) : IpcLineRead

    /** The peer closed the connection before a whole line arrived; an unterminated tail is dropped. */
    data object Closed : IpcLineRead

    /** The deadline passed before a whole line arrived. */
    data object TimedOut : IpcLineRead
}

/** A line grew past the client's limit without a newline; the connection is not read any further. */
class IpcLineTooLongException(
    val limit: Int,
) : IOException("the IPC line is longer than $limit bytes")

/**
 * Single-threaded newline-delimited UTF-8 IPC client for blocking or non-blocking channels.
 * Buffers raw bytes until `\n` so split multi-byte characters decode intact; non-blocking waits use a [Selector].
 */
class IpcLineClient(
    private val channel: ByteChannel,
    private val maxLineBytes: Int = DEFAULT_MAX_LINE_BYTES,
) {
    private var buffer = ByteArray(INITIAL_BUFFER_BYTES)
    private var length = 0

    // Offset up to which no newline exists, avoiding re-scanning partial reads.
    private var scanned = 0

    /** Bytes received past the end of the last returned line. */
    fun pendingBytes(): Int = length

    /** Writes [line] with a trailing `\n`; rejects embedded line breaks. Returns false on deadline. */
    fun writeLine(
        line: String,
        deadlineNanos: Long = NO_DEADLINE,
    ): Boolean {
        require('\n' !in line && '\r' !in line) { "an IPC request line holds no line break; escape it in the JSON string" }
        val out = ByteBuffer.wrap((line + "\n").toByteArray(Charsets.UTF_8))
        while (out.hasRemaining()) {
            channel.write(out)
            if (!out.hasRemaining()) break
            if (deadlinePassed(deadlineNanos)) return false
            awaitReady(SelectionKey.OP_WRITE, deadlineNanos)
        }
        return true
    }

    /** Returns the next line, [IpcLineRead.Closed], or [IpcLineRead.TimedOut]; throws [IpcLineTooLongException]. */
    fun readLine(deadlineNanos: Long = NO_DEADLINE): IpcLineRead {
        var read = false
        while (true) {
            takeLine()?.let { return IpcLineRead.Line(it) }
            if (length > maxLineBytes) throw IpcLineTooLongException(maxLineBytes)
            if (read && deadlinePassed(deadlineNanos)) return IpcLineRead.TimedOut
            if (length == buffer.size) buffer = buffer.copyOf(buffer.size * 2)
            val n = channel.read(ByteBuffer.wrap(buffer, length, buffer.size - length))
            read = true
            when {
                n < 0 -> return IpcLineRead.Closed
                n > 0 -> length += n
                deadlinePassed(deadlineNanos) -> return IpcLineRead.TimedOut
                else -> awaitReady(SelectionKey.OP_READ, deadlineNanos)
            }
        }
    }

    // One selector per wait, closed before return so a later configureBlocking() succeeds.
    private fun awaitReady(
        interestOps: Int,
        deadlineNanos: Long,
    ) {
        val selectable = channel as? SelectableChannel ?: return fallbackWait(deadlineNanos)
        if (selectable.isBlocking) return // the next read or write blocks, as a blocking channel's always did
        try {
            Selector.open().use { selector ->
                selectable.register(selector, interestOps)
                val remainingMs =
                    if (deadlineNanos == NO_DEADLINE) 0L // select blocks until ready, as a blocking channel would
                    else TimeUnit.NANOSECONDS.toMillis((deadlineNanos - System.nanoTime()).coerceAtLeast(0L))
                if (remainingMs <= 0L && deadlineNanos != NO_DEADLINE) return
                selector.select(remainingMs)
            }
        } catch (_: CancelledKeyException) {
            // The channel is gone; the next read answers Closed.
        } catch (_: IOException) {
            // The selector died with the channel; the next read answers Closed or TimedOut.
        }
    }

    // A channel the selector cannot watch: the old 5 ms sleep, so a test fake behaves as it did.
    private fun fallbackWait(deadlineNanos: Long) {
        if (!deadlinePassed(deadlineNanos)) Thread.sleep(POLL_MS)
    }

    private fun deadlinePassed(deadlineNanos: Long): Boolean = deadlineNanos != NO_DEADLINE && System.nanoTime() >= deadlineNanos

    private fun takeLine(): String? {
        var newline = -1
        for (i in scanned until length) {
            if (buffer[i] == NEWLINE) {
                newline = i
                break
            }
        }
        if (newline < 0) {
            scanned = length
            return null
        }
        // The limit is on the line itself: bytes of later lines that the same read brought are not counted.
        if (newline > maxLineBytes) throw IpcLineTooLongException(maxLineBytes)
        val line = String(buffer, 0, newline, Charsets.UTF_8)
        val rest = length - newline - 1
        System.arraycopy(buffer, newline + 1, buffer, 0, rest)
        length = rest
        scanned = 0
        return line
    }

    companion object {
        /** No deadline: a blocking connection that the peer ends. */
        const val NO_DEADLINE: Long = Long.MAX_VALUE

        /** Far above any reply of the daemon (a listing of a large folder is megabytes), well below the heap. */
        const val DEFAULT_MAX_LINE_BYTES: Int = 64 * 1024 * 1024

        private const val INITIAL_BUFFER_BYTES = 8192
        private const val POLL_MS = 5L
        private const val NEWLINE = '\n'.code.toByte()
    }
}

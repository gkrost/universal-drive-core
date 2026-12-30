package org.krost.unidrive.sync

import kotlinx.coroutines.runBlocking
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.net.Socket
import java.net.SocketAddress
import java.net.SocketOption
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.channels.spi.SelectorProvider
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1718: the JDK copies all that a heap buffer still holds into a native buffer at every write, sent or
 * not. A large reply that goes out in partial writes was copied again and again.
 */
class IpcWriteAllTest {
    /** Takes at most [accepts] bytes a write, nothing at every third one, and notes what each write was offered. */
    private class Peer(
        private val accepts: Int,
        private val broken: Boolean = false,
    ) : SocketChannel(SelectorProvider.provider()) {
        val offered = mutableListOf<Int>()
        val received = ByteArrayOutputStream()

        override fun write(src: ByteBuffer): Int {
            offered += src.remaining()
            if (broken) throw IOException("the pipe is gone")
            if (offered.size % 3 == 0) return 0
            val taken = ByteArray(minOf(accepts, src.remaining()))
            src.get(taken)
            received.write(taken)
            return taken.size
        }

        override fun write(srcs: Array<out ByteBuffer>, offset: Int, length: Int): Long = unused()
        override fun read(dst: ByteBuffer): Int = unused()
        override fun read(dsts: Array<out ByteBuffer>, offset: Int, length: Int): Long = unused()
        override fun bind(local: SocketAddress?): SocketChannel = unused()
        override fun <T> setOption(name: SocketOption<T>, value: T): SocketChannel = unused()
        override fun <T> getOption(name: SocketOption<T>): T = unused()
        override fun supportedOptions(): Set<SocketOption<*>> = emptySet()
        override fun shutdownInput(): SocketChannel = this
        override fun shutdownOutput(): SocketChannel = this
        override fun socket(): Socket = unused()
        override fun isConnected() = true
        override fun isConnectionPending() = false
        override fun connect(remote: SocketAddress): Boolean = unused()
        override fun finishConnect() = true
        override fun getRemoteAddress(): SocketAddress = unused()
        override fun getLocalAddress(): SocketAddress = unused()
        override fun implCloseSelectableChannel() = Unit
        override fun implConfigureBlocking(block: Boolean) = Unit

        private fun unused(): Nothing = throw UnsupportedOperationException()
    }

    private val reply = ByteArray(1_000_003) { (it % 251).toByte() }

    @Test
    fun `a large reply is offered in slices and arrives whole and in order`() {
        for (accepts in intArrayOf(1_000_003, 256 * 1024, 8 * 1024 + 1)) {
            val peer = Peer(accepts)
            val buf = ByteBuffer.wrap(reply)

            runBlocking { writeAllNonBlocking(peer, buf, writeTimeoutNs = 20_000_000_000L) }

            assertContentEquals(reply, peer.received.toByteArray())
            assertFalse(buf.hasRemaining())
            assertTrue(peer.offered.max() <= 256 * 1024, "one write was offered ${peer.offered.max()} bytes")
        }
    }

    @Test
    fun `a write that fails leaves the buffer its whole rest`() {
        val buf = ByteBuffer.wrap(reply)

        assertFailsWith<IOException> { runBlocking { writeAllNonBlocking(Peer(accepts = 0, broken = true), buf, writeTimeoutNs = 1L) } }

        assertEquals(reply.size, buf.remaining())
    }

    @Test
    fun `a slice that starts in the last 256 KiB below the largest limit stays inside it`() {
        // `position + WRITE_SLICE_BYTES` evaluated first went negative there, and a negative limit is refused by limit().
        assertEquals(Int.MAX_VALUE, nextSliceLimit(Int.MAX_VALUE - 1000, Int.MAX_VALUE))
        assertEquals(Int.MAX_VALUE - 300_000 + 256 * 1024, nextSliceLimit(Int.MAX_VALUE - 300_000, Int.MAX_VALUE))
        assertEquals(256 * 1024, nextSliceLimit(0, reply.size))
    }
}

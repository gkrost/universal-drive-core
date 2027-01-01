package org.krost.unidrive.sync

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/** Thrown when a cancellable request's client disconnected mid-flight. */
internal class IpcPeerGoneException(connId: String, cause: Throwable) : IOException("client $connId went away", cause)

/**
 * Watches an in-flight request's socket via [IpcReadSelector.watchPeerAfter] (no timer per request).
 * Pipelined bytes are buffered into `readAhead`; EOF/reset invokes [peerGone] immediately.
 */
internal class IpcPeerWatch(
    private val selector: IpcReadSelector,
    private val maxReadAhead: Int,
    private val peerGone: (connId: String) -> Unit,
) {
    private val log = LoggerFactory.getLogger(IpcPeerWatch::class.java)

    val started = AtomicInteger()

    suspend fun <T> around(
        client: SocketChannel,
        connId: String,
        readAhead: java.io.ByteArrayOutputStream,
        cancelOnPeerGone: Boolean,
        handler: suspend () -> T,
    ): T {
        val peerWentAway = AtomicBoolean(false)
        return coroutineScope {
            val scope = this
            val work = async { handler() }
            val lock = Any()
            var finished = false
            var watch: Job? = null
            selector.watchPeerAfter(client) {
                // On the selector thread: only start the job, under the lock the end of the request takes too.
                synchronized(lock) {
                    if (!finished) {
                        started.incrementAndGet()
                        watch =
                            scope.launch {
                                if (watchPeer(client, connId, readAhead) && cancelOnPeerGone) {
                                    peerWentAway.set(true)
                                    work.cancel()
                                }
                            }
                    }
                }
            }
            try {
                work.await()
            } catch (e: CancellationException) {
                if (peerWentAway.get()) throw IpcPeerGoneException(connId, e)
                throw e
            } finally {
                selector.cancelPeerWatch(client)
                synchronized(lock) { finished = true }
                watch?.cancelAndJoin()
            }
        }
    }

    private suspend fun watchPeer(
        client: SocketChannel,
        connId: String,
        readAhead: java.io.ByteArrayOutputStream,
    ): Boolean {
        val buf = ByteBuffer.allocate(CHUNK)
        try {
            // A peer that sends more than one request's worth meanwhile is left in the socket for the reader.
            while (readAhead.size() < maxReadAhead) {
                buf.clear()
                val n = client.read(buf)
                when {
                    n < 0 -> break
                    n == 0 -> selector.awaitReadable(client)
                    else -> readAhead.write(buf.array(), 0, n)
                }
            }
            if (readAhead.size() >= maxReadAhead) return false
        } catch (e: IOException) {
            log.debug("IPC: connection id={} failed while a request ran: {}", connId, e.message)
        }
        log.debug("IPC: client id={} went away while a request ran", connId)
        peerGone(connId)
        return true
    }

    private companion object {
        const val CHUNK = 4096
    }
}

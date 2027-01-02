package org.krost.unidrive.sync

import kotlinx.coroutines.CancellableContinuation
import kotlinx.coroutines.suspendCancellableCoroutine
import org.krost.unidrive.MdcSnapshot
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.channels.CancelledKeyException
import java.nio.channels.ClosedChannelException
import java.nio.channels.SelectionKey
import java.nio.channels.Selector
import java.nio.channels.SocketChannel
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import kotlin.coroutines.resume

/**
 * Shared level-triggered [Selector] that wakes non-blocking [IpcServer] readers when data arrives or a timeout expires.
 * Closing a channel does not interrupt a selector; call [wake] or [forget].
 */
internal class IpcReadSelector(private val peerWatchAfterMs: Long = DEFAULT_PEER_WATCH_AFTER_MS) : AutoCloseable {
    private val log = LoggerFactory.getLogger(IpcReadSelector::class.java)
    private val selector: Selector = Selector.open()

    // Single source of truth so each waiter is resumed once.
    private val waiting = ConcurrentHashMap<SocketChannel, CancellableContinuation<Unit>>()
    private val toArm = ConcurrentLinkedQueue<SocketChannel>()

    private val deadlines = ConcurrentHashMap<SocketChannel, Long>()

    // Arms a peer watch on the selector thread after peerWatchAfterMs without allocating a timer per request.
    private val peerWatchArmed = ConcurrentHashMap.newKeySet<SocketChannel>()
    private val peerWatchDue = ConcurrentHashMap<SocketChannel, Long>()
    private val peerWatchActions = ConcurrentHashMap<SocketChannel, () -> Unit>()

    @Volatile
    private var closed = false

    // Captured before the selector thread starts so its logs carry the daemon MDC.
    private val logContext = MdcSnapshot.capture()

    private val thread =
        Thread(::run, "ipc-select").apply {
            isDaemon = true
            start()
        }

    /**
     * Suspends until [channel] is readable, closed, or [timeoutMs] elapses.
     * Uses selector-managed deadlines instead of `withTimeoutOrNull` to avoid cancellation stack traces on idle connections.
     */
    suspend fun awaitReadable(
        channel: SocketChannel,
        timeoutMs: Long? = null,
        armsPeerWatch: Boolean = false,
    ) {
        if (closed) throw IOException("the IPC read selector is closed")
        suspendCancellableCoroutine { cont ->
            cancelPeerWatch(channel)
            if (armsPeerWatch) peerWatchArmed.add(channel) else peerWatchArmed.remove(channel)
            waiting[channel] = cont
            if (timeoutMs != null) deadlines[channel] = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
            cont.invokeOnCancellation {
                if (waiting.remove(channel, cont)) deadlines.remove(channel)
            }
            toArm.add(channel)
            selector.wakeup()
            // Close may have raced between the check above and registration.
            if (closed || !channel.isOpen) wake(channel)
        }
    }

    /** Runs non-blocking [action] on the selector thread after [peerWatchAfterMs] unless cancelled first. */
    fun watchPeerAfter(
        channel: SocketChannel,
        action: () -> Unit,
    ) {
        if (closed) return
        peerWatchActions[channel] = action
        if (peerWatchDue.putIfAbsent(channel, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(peerWatchAfterMs)) == null) runCatching { selector.wakeup() }
    }

    fun cancelPeerWatch(channel: SocketChannel): Boolean {
        peerWatchActions.remove(channel)
        return peerWatchDue.remove(channel) != null
    }

    fun forget(channel: SocketChannel) {
        peerWatchArmed.remove(channel)
        cancelPeerWatch(channel)
        wake(channel)
    }

    internal val armedChannels: Int get() = peerWatchArmed.size

    internal fun nearestDeadlineMs(): Long? = nearestNs()?.let { TimeUnit.NANOSECONDS.toMillis(it - System.nanoTime()) }

    private fun nearestNs(): Long? =
        minOf(deadlines.values.minOrNull() ?: Long.MAX_VALUE, peerWatchDue.values.minOrNull() ?: Long.MAX_VALUE).takeIf { it != Long.MAX_VALUE }

    fun wake(channel: SocketChannel) {
        deadlines.remove(channel)
        waiting.remove(channel)?.resume(Unit)
    }

    private fun run() {
        logContext.applyToThisThread()
        try {
            while (!closed) {
                while (true) arm(toArm.poll() ?: break)
                val sleepNs = nearestNs()?.let { it - System.nanoTime() }
                if (sleepNs == null) selector.select() else selector.select(maxOf(1L, TimeUnit.NANOSECONDS.toMillis(sleepNs + NANOS_PER_MS - 1)))
                val now = System.nanoTime()
                deadlines.entries.filter { now - it.value >= 0 }.forEach { wake(it.key) }
                peerWatchDue.entries.filter { now - it.value >= 0 }.forEach { due ->
                    if (peerWatchDue.remove(due.key, due.value)) peerWatchActions.remove(due.key)?.let { runCatching(it) }
                }
                val keys = selector.selectedKeys().iterator()
                while (keys.hasNext()) {
                    val key = keys.next()
                    keys.remove()
                    try {
                        key.interestOps(0)
                    } catch (_: CancelledKeyException) {
                        // the channel was closed; the waiter is woken below and finds out on its read
                    }
                    val channel = key.channel() as SocketChannel
                    if (peerWatchArmed.contains(channel)) peerWatchDue[channel] = now + TimeUnit.MILLISECONDS.toNanos(peerWatchAfterMs)
                    wake(channel)
                }
            }
        } catch (e: Exception) {
            if (!closed) log.error("IPC read selector failed; the connections close", e)
        } finally {
            closed = true
            runCatching { selector.close() }
            // Waiters resume and fail on their next read or wait, which ends their connections.
            waiting.keys.toList().forEach(::wake)
        }
    }

    private fun arm(channel: SocketChannel) {
        if (!channel.isOpen) return wake(channel)
        try {
            val key = channel.keyFor(selector)
            if (key == null) channel.register(selector, SelectionKey.OP_READ) else key.interestOps(SelectionKey.OP_READ)
        } catch (_: ClosedChannelException) {
            wake(channel)
        } catch (_: CancelledKeyException) {
            wake(channel)
        }
    }

    internal companion object {
        private const val NANOS_PER_MS = 1_000_000L

        const val DEFAULT_PEER_WATCH_AFTER_MS = 100L
    }

    override fun close() {
        closed = true
        runCatching { selector.wakeup() }
        thread.join(2_000)
    }
}

internal fun ByteArray.indexOfNewline(from: Int): Int {
    for (i in from until size) if (this[i] == '\n'.code.toByte()) return i
    return -1
}

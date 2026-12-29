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
 * Wakes the per-connection reader of [IpcServer] when its socket has data (archive#687), so a request is
 * read at once and an idle connection costs nothing between its timeout checks.
 *
 * One daemon thread owns one [Selector] for all connections. A reader that found its non-blocking
 * channel empty calls [awaitReadable]; the thread resumes it when the channel becomes readable (the
 * selector is level-triggered, so data that arrived between the empty read and the registration is
 * not lost). The channels stay non-blocking: other coroutines write to them through the server's
 * non-blocking write with its own timeout, which a blocking read would take away.
 *
 * Interest is registered per wait and cleared when it fires, so a connection whose reader is busy
 * with a handler is not reported again until it waits again. A channel closed by someone else is
 * woken with [wake]: closing alone does not interrupt a selector.
 */
internal class IpcReadSelector(private val peerWatchAfterMs: Long = DEFAULT_PEER_WATCH_AFTER_MS) : AutoCloseable {
    private val log = LoggerFactory.getLogger(IpcReadSelector::class.java)
    private val selector: Selector = Selector.open()

    // The reader waiting on each channel: the single source of truth, so a waiter is resumed once
    // by whoever removes it first (the selector thread, wake, or close).
    private val waiting = ConcurrentHashMap<SocketChannel, CancellableContinuation<Unit>>()
    private val toArm = ConcurrentLinkedQueue<SocketChannel>()

    // When a timed waiter is resumed without data (System.nanoTime). A waiter that was resumed or cancelled has no entry.
    private val deadlines = ConcurrentHashMap<SocketChannel, Long>()

    // #1081: the peer watch of a request that is still running [peerWatchAfterMs] after its line arrived, without a timer per
    // request. The selector thread, which wakes for the line anyway, sets the due time of a channel whose waiter asked for it
    // (armsPeerWatch); the request takes it back ([cancelPeerWatch], or the reader's next wait) when it ends first, so a fast
    // request costs a few map operations. [peerWatchActions] holds what to start when the time comes.
    private val peerWatchArmed = ConcurrentHashMap.newKeySet<SocketChannel>()
    private val peerWatchDue = ConcurrentHashMap<SocketChannel, Long>()
    private val peerWatchActions = ConcurrentHashMap<SocketChannel, () -> Unit>()

    @Volatile
    private var closed = false

    // gkrost/unidrive-cli#225: the selector thread's lines carry the MDC (profile, build) of the daemon whose IPC server made it.
    // Declared before the thread, which starts at once.
    private val logContext = MdcSnapshot.capture()

    private val thread =
        Thread(::run, "ipc-select").apply {
            isDaemon = true
            start()
        }

    /**
     * Returns when [channel] has data, reached end of stream, or was closed ([wake] / [close]), or, with
     * [timeoutMs], when that long has passed; the caller reads to find out which. The timeout is the selector
     * thread's own: it sleeps until the nearest deadline and resumes the waiter normally. A coroutine timeout
     * (`withTimeoutOrNull`) cancels the waiter with an exception instead, and builds a stack trace for it each
     * time: about 1.5 a second on a daemon with two idle connections, all day. Cancellable. Throws
     * [IOException] once this selector is closed.
     */
    suspend fun awaitReadable(
        channel: SocketChannel,
        timeoutMs: Long? = null,
        armsPeerWatch: Boolean = false,
    ) {
        if (closed) throw IOException("the IPC read selector is closed")
        suspendCancellableCoroutine { cont ->
            cancelPeerWatch(channel) // the request that ran before this wait is over
            if (armsPeerWatch) peerWatchArmed.add(channel) else peerWatchArmed.remove(channel)
            waiting[channel] = cont
            if (timeoutMs != null) deadlines[channel] = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
            cont.invokeOnCancellation {
                if (waiting.remove(channel, cont)) deadlines.remove(channel)
            }
            toArm.add(channel)
            selector.wakeup()
            // A close that slipped in between the checks above and the registration.
            if (closed || !channel.isOpen) wake(channel)
        }
    }

    /**
     * Runs [action] on the selector thread when [peerWatchAfterMs] have passed since the data that woke the reader of [channel]
     * (a wait with `armsPeerWatch`), unless [cancelPeerWatch] or the reader's next wait came first. [action] must not block.
     * Without such a due time (a second request of one read) one is set now, which wakes the selector once.
     */
    fun watchPeerAfter(
        channel: SocketChannel,
        action: () -> Unit,
    ) {
        // A failed or closed selector has no thread to run a watch on; the request runs unwatched, like before the selector.
        if (closed) return
        peerWatchActions[channel] = action
        if (peerWatchDue.putIfAbsent(channel, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(peerWatchAfterMs)) == null) runCatching { selector.wakeup() }
    }

    /** Takes back the watch of [channel] that has not started yet; true when there was one. */
    fun cancelPeerWatch(channel: SocketChannel): Boolean {
        peerWatchActions.remove(channel)
        return peerWatchDue.remove(channel) != null
    }

    /** The connection of [channel] has ended: nothing waits for it and no watch is armed (gkrost/unidrive-cli#1081). */
    fun forget(channel: SocketChannel) {
        peerWatchArmed.remove(channel)
        cancelPeerWatch(channel)
        wake(channel)
    }

    /** How many channels hold a peer-watch arm: the armed set must be empty once every connection ended. For tests. */
    internal val armedChannels: Int get() = peerWatchArmed.size

    /** Milliseconds until the nearest deadline the selector thread sleeps for, or null when it sleeps until an event. For tests. */
    internal fun nearestDeadlineMs(): Long? = nearestNs()?.let { TimeUnit.NANOSECONDS.toMillis(it - System.nanoTime()) }

    private fun nearestNs(): Long? =
        minOf(deadlines.values.minOrNull() ?: Long.MAX_VALUE, peerWatchDue.values.minOrNull() ?: Long.MAX_VALUE).takeIf { it != Long.MAX_VALUE }

    /** Resumes the reader waiting on [channel], if any; called after the channel was closed by another path. */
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

        // gkrost/unidrive-cli#23: a request that runs this long has its connection watched for the client going away.
        const val DEFAULT_PEER_WATCH_AFTER_MS = 100L
    }

    override fun close() {
        closed = true
        runCatching { selector.wakeup() }
        thread.join(2_000)
    }
}

// The index of the first '\n' byte at or after [from], or -1 (archive#1054 S2); the line splitter of IpcServer's readers.
internal fun ByteArray.indexOfNewline(from: Int): Int {
    for (i in from until size) if (this[i] == '\n'.code.toByte()) return i
    return -1
}

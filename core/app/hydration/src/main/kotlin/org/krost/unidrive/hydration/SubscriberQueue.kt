package org.krost.unidrive.hydration

import kotlinx.coroutines.channels.Channel
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * One subscribed connection's queue. [wake] (conflated) signals the writer; closing it ends the writer once drained.
 * The capacity is [liveCapacity] plus the initial replay, so a replay is never cut. [isTerminal] elements are not dropped
 * while others can be; [seqOf] ascends in offer order. Two deques, so dropping the oldest droppable element is O(1)
 * under the fan-out lock.
 */
internal class SubscriberQueue<E>(
    replay: List<E>,
    private val liveCapacity: Int,
    private val terminalHardCap: Int,
    private val isTerminal: (E) -> Boolean,
    private val seqOf: (E) -> Long,
) {
    private val lock = Any()
    private val terminal = ArrayDeque<E>()
    private val other = ArrayDeque<E>()
    val wake = Channel<Unit>(Channel.CONFLATED)
    val dropped = AtomicInteger(0)

    // The replay is extra room only while still queued.
    private val replayTailSeq = replay.lastOrNull()?.let(seqOf) ?: Long.MIN_VALUE
    private var replayPending = replay.size

    /** Dispatch number of the last element polled (or the start). */
    @Volatile
    var lastPolledSeq: Long = Long.MIN_VALUE

    private val polls = AtomicLong(0)
    private var pollsAtLastLook = -1L

    /**
     * True when nothing before [seq] was polled since the previous call: not reading as the ring nears [seq]. Under the
     * fan-out lock.
     */
    fun notReadingBefore(seq: Long): Boolean {
        if (lastPolledSeq >= seq) return false
        val now = polls.get()
        return (now == pollsAtLastLook).also { pollsAtLastLook = now }
    }

    init {
        replay.forEach(::enqueue)
        if (replay.isNotEmpty()) wake.trySend(Unit)
    }

    /**
     * Over capacity drops the oldest non-terminal element. True when only outcomes are queued and exceed the hard cap:
     * the caller disconnects the subscriber.
     */
    fun offer(element: E): Boolean {
        var overHardCap = false
        synchronized(lock) {
            enqueue(element)
            if (terminal.size + other.size > liveCapacity + replayPending && other.isNotEmpty()) {
                other.removeFirst()
                dropped.incrementAndGet()
            }
            // Outcomes are never dropped, so the cap bounds them.
            if (terminal.size > terminalHardCap) overHardCap = true
        }
        wake.trySend(Unit)
        return overHardCap
    }

    fun poll(): E? =
        synchronized(lock) {
            val t = terminal.firstOrNull()
            val o = other.firstOrNull()
            val next =
                when {
                    t == null -> other.removeFirstOrNull()
                    o == null || seqOf(t) < seqOf(o) -> terminal.removeFirst()
                    else -> other.removeFirst()
                }
            if (next != null) {
                val seq = seqOf(next)
                if (seq <= replayTailSeq && replayPending > 0) replayPending--
                lastPolledSeq = seq
                polls.incrementAndGet()
            }
            next
        }

    private fun enqueue(element: E) {
        if (isTerminal(element)) terminal.addLast(element) else other.addLast(element)
    }

    fun close() {
        wake.close()
    }
}

package org.krost.unidrive.sync

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import org.krost.unidrive.ipc.LostEvent
import java.util.concurrent.ConcurrentHashMap

/**
 * gkrost/unidrive-cli#926 S3: the `sync.subscribe` stream, shaped like the hydration event stream. Every subscriber gets its own
 * bounded queue ([capacity] lines) and its own writer coroutine. [offer] never waits on a socket, so a subscriber that reads
 * nothing delays nobody else. When a queue is full, its oldest line is dropped and counted, and the writer sends one
 * `{"event":"lost","since_last":N}` line ahead of the line that followed the gap; a gap the shared stage left before a line
 * ([offer]'s `lostBefore`, gkrost/unidrive-cli#1333) is reported the same way. A gap with no line after it reaches the
 * subscriber as a marker ([offer]'s `line` of null, gkrost/unidrive-cli#1333): a `lost` line alone. [write] answers false
 * for a connection that is gone; its writer then ends.
 *
 * A subscriber is handed the lines from its `startSeq` on, and a held one ([add]) writes nothing until [release]: its state dump
 * goes first. A repeat [add] keeps the queue and the writer it has. A subscriber that [remove] stops delivers nothing after the
 * line it is writing: what it still held is dropped, not written.
 */
internal class IpcSyncFanOut(
    private val scope: CoroutineScope,
    private val write: suspend (connectionId: String, line: String) -> Boolean,
    private val capacity: Int = QUEUE_CAPACITY,
) {
    // A queued line (null for a marker that stands for its lost lines alone) and the lines lost right before it.
    private class Entry(
        val line: String?,
        var lostBefore: Long,
    )

    // `lines`, `held` and `stopped` are read and written under the subscriber's monitor.
    private class Subscriber(
        val startSeq: Long,
        var held: Boolean,
    ) {
        val lines = ArrayDeque<Entry>()
        val wake = Channel<Unit>(Channel.CONFLATED)
        var stopped = false

        // Read by [stop] from the thread that closes a connection, written by [add] on another.
        @Volatile
        var job: Job? = null
    }

    private val subscribers = ConcurrentHashMap<String, Subscriber>()

    /** Subscribes [connectionId] to the lines from [startSeq] on; false, and nothing changed, when it is subscribed already. */
    fun add(
        connectionId: String,
        startSeq: Long = 0,
        held: Boolean = false,
    ): Boolean {
        val sub = Subscriber(startSeq, held)
        if (subscribers.putIfAbsent(connectionId, sub) != null) return false
        sub.job =
            scope.launch {
                try {
                    drain(connectionId, sub)
                } finally {
                    subscribers.remove(connectionId, sub)
                    sub.wake.close()
                }
            }
        return true
    }

    /** Lets a held subscriber's writer start. */
    fun release(connectionId: String) {
        val sub = subscribers[connectionId] ?: return
        synchronized(sub) { sub.held = false }
        sub.wake.trySend(Unit)
    }

    fun remove(connectionId: String) {
        subscribers.remove(connectionId)?.let { stop(it) }
    }

    fun clear() {
        // The map's own iterator is weakly consistent; a snapshot by size-then-iterator can throw when a subscriber leaves meanwhile.
        for (connectionId in subscribers.keys) remove(connectionId)
    }

    /** True while [connectionId] has a subscriber that has not been stopped or ended. */
    internal fun isSubscribed(connectionId: String): Boolean = subscribers.containsKey(connectionId)

    /**
     * Deals [line], the stream's line [seq], to every subscriber from [seq] on; [lostBefore] lines right before it were lost.
     * A marker ([line] null) is no line of its own: a subscriber gets only the `lost` line for the losses from its start on,
     * and where none of them are its own it gets nothing at all.
     */
    fun offer(
        line: String?,
        seq: Long = 0,
        lostBefore: Long = 0,
    ) {
        for (sub in subscribers.values) {
            if (line != null && seq < sub.startSeq) continue // its state dump shows this line already
            synchronized(sub) {
                // It is out of the map by now; this iteration may still hold it.
                if (sub.stopped) return@synchronized
                // Only the lost lines from its start on are its own.
                val lost = minOf(lostBefore, seq - sub.startSeq)
                if (line == null && lost <= 0) return@synchronized // the marker holds no loss of its own for this subscriber
                val entry = Entry(line, lost)
                if (sub.lines.size >= capacity) {
                    val gone = sub.lines.removeFirst()
                    (sub.lines.firstOrNull() ?: entry).lostBefore += gone.lostBefore + 1
                }
                sub.lines.addLast(entry)
            }
            sub.wake.trySend(Unit)
        }
    }

    private suspend fun drain(
        connectionId: String,
        sub: Subscriber,
    ) {
        while (true) {
            val next =
                synchronized(sub) {
                    if (sub.stopped) return
                    if (sub.held) null else sub.lines.removeFirstOrNull()
                }
            if (next == null) {
                if (sub.wake.receiveCatching().isClosed) return
                continue
            }
            if (next.lostBefore > 0 && !write(connectionId, LostEvent(sinceLast = next.lostBefore).encode())) return
            if (next.line != null && !write(connectionId, next.line)) return
        }
    }

    // The line the writer is writing now still goes out whole; nothing it held behind that line does.
    private fun stop(sub: Subscriber) {
        synchronized(sub) {
            sub.stopped = true
            sub.lines.clear()
        }
        sub.job?.cancel()
        sub.wake.close()
    }

    companion object {
        const val QUEUE_CAPACITY = 256
    }
}

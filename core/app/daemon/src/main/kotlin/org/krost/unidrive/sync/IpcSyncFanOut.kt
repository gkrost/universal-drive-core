package org.krost.unidrive.sync

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import org.krost.unidrive.ipc.LostEvent
import java.util.concurrent.ConcurrentHashMap

/**
 * Per-subscriber bounded queue and writer coroutine for `sync.subscribe`.
 * [offer] never blocks on sockets; full queues drop oldest entries and emit a `lost` event ahead of the next line.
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

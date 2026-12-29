package org.krost.unidrive.sync

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import org.krost.unidrive.ipc.ActionCountEvent
import org.krost.unidrive.ipc.ActionProgressEvent
import org.krost.unidrive.ipc.ScanProgressEvent
import org.krost.unidrive.ipc.SyncStartedEvent
import java.util.concurrent.atomic.AtomicLong

/**
 * The `sync.subscribe` stream of an [IpcServer] up to the subscribers' queues: [emit] puts a line on the shared stage (a
 * bounded channel, [capacity] lines) without waiting, and one loop deals each line to the [IpcSyncFanOut]'s queues.
 *
 * gkrost/unidrive-cli#1333: every emitted line gets the next number, refused or not, under [lock]. A line the full stage
 * refuses is counted onto the next line it takes, and every subscriber is told with a `lost` line where that gap is. The
 * refused line is the last of a burst, so there may be no successor: the first refusal starts one flusher that puts a marker
 * without a line on the stage once it has room, and the marker is dealt as a `lost` line alone. A refusal while a flusher
 * waits is carried by that marker, for it takes the refused count at its turn; a successor takes the count first, so nothing
 * is reported twice. A subscriber starts at a number taken under the same lock as the state its dump shows ([subscribe]):
 * what was emitted before is in the dump and is not handed to it, what comes after waits in its queue until the dump is
 * written.
 */
internal class IpcSyncStream(
    private val capacity: Int = SHARED_CAPACITY,
) {
    private class Line(
        val seq: Long,
        val json: String?,
        val lostBefore: Long,
    )

    private val channel = Channel<Line>(capacity)
    private val lock = Any()

    // Under [lock]: the number of the next line, the lines refused since the stage last took one, and whether a flusher
    // still waits to put a refused-only marker on the stage.
    private var nextSeq = 0L
    private var refusedSinceLast = 0L
    private var markerWaiting = false

    @Volatile
    var state: IpcServer.SyncState? = null

    @Volatile
    private var fanOut: IpcSyncFanOut? = null

    // Where the flusher of a refused line runs; null before [start], when a refusal can only wait for a successor.
    private var scope: CoroutineScope? = null

    /** Lines the shared stage refused because it was full. */
    val refused = AtomicLong(0)

    fun start(
        scope: CoroutineScope,
        write: suspend (connectionId: String, line: String) -> Boolean,
    ): Job {
        val f = IpcSyncFanOut(scope, write)
        fanOut = f
        this.scope = scope
        return scope.launch { for (line in channel) f.offer(line.json, line.seq, line.lostBefore) }
    }

    /**
     * Puts [json] on the shared stage; [newState] steps the state a subscriber's dump starts from, applied with the line
     * under [lock]. False when the stage was full and refused it; a refusal is then flushed as a `lost` line of its own
     * when no successor carries its count.
     */
    fun emit(
        json: String,
        newState: ((IpcServer.SyncState?) -> IpcServer.SyncState)? = null,
    ): Boolean {
        synchronized(lock) {
            if (newState != null) state = newState(state)
            // trySend on a closed channel reports "closed" instead of throwing: a closed stage is neither sent to nor counted as a drop.
            val r = channel.trySend(Line(nextSeq++, json, refusedSinceLast))
            if (r.isSuccess) refusedSinceLast = 0
            if (r.isSuccess || r.isClosed) return true
            refusedSinceLast++
            val s = scope
            if (s != null && !markerWaiting) {
                markerWaiting = true
                s.launch {
                    val marker =
                        synchronized(lock) {
                            markerWaiting = false
                            Line(nextSeq++, json = null, lostBefore = refusedSinceLast.also { refusedSinceLast = 0 })
                        }
                    // The stage may have closed on the server's stop while the marker waited for room: then it is neither
                    // sent nor counted, like any line refused at the same moment.
                    runCatching { channel.send(marker) }
                }
            }
        }
        refused.incrementAndGet()
        return false
    }

    /**
     * `sync.subscribe` for [connectionId]: [dump] writes the state the stream starts from, then the lines emitted after it follow.
     * A connection that is subscribed already keeps its queue and gets no second dump.
     */
    suspend fun subscribe(
        connectionId: String,
        dump: suspend (IpcServer.SyncState?) -> Unit,
    ) {
        val f = fanOut ?: return
        val start = synchronized(lock) { if (f.add(connectionId, nextSeq, held = true)) state else return }
        try {
            dump(start)
        } finally {
            f.release(connectionId)
        }
    }

    /** A subscriber without a state dump (the tests' own `sync.subscribe` verbs): the lines emitted from now on. */
    fun subscribeNow(connectionId: String) {
        val f = fanOut ?: return
        synchronized(lock) { f.add(connectionId, nextSeq) }
    }

    /** Runs [block] holding the lock [emit] and [subscribe] take: what a subscribe sees, it sees with [block]'s view. */
    fun <T> underLock(block: () -> T): T = synchronized(lock, block)

    fun remove(connectionId: String) {
        fanOut?.remove(connectionId)
    }

    fun clear() {
        fanOut?.clear()
    }

    fun close() {
        channel.close()
    }

    companion object {
        const val SHARED_CAPACITY = 256

        /** The state dump of a new subscriber: one line per fact [state] holds. */
        fun dumpLines(
            state: IpcServer.SyncState,
            timestamp: String,
        ): List<String> {
            val lines = mutableListOf(SyncStartedEvent(profile = state.profile, timestamp = timestamp).encode())
            if (state.phase != null) {
                lines += ScanProgressEvent(profile = state.profile, phase = state.phase, count = state.scanCount, timestamp = timestamp).encode()
            }
            if (state.actionTotal > 0) lines += ActionCountEvent(profile = state.profile, total = state.actionTotal, timestamp = timestamp).encode()
            if (state.actionIndex > 0 && state.lastAction != null) {
                lines +=
                    ActionProgressEvent(
                        profile = state.profile,
                        index = state.actionIndex,
                        total = state.actionTotal,
                        action = state.lastAction,
                        path = state.lastPath ?: "",
                        timestamp = timestamp,
                    ).encode()
            }
            return lines
        }
    }
}

package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import org.krost.unidrive.ipc.LostEvent
import org.krost.unidrive.ipc.SubscribedReply
import java.util.concurrent.ConcurrentHashMap

/**
 * The `hydration.subscribe` stream: event numbering, replay ring, per-subscriber queues and writers
 * (docs/dev/specs/ipc-write-protocol.md). [onSequenced] sees every event with its numbered line, under the fan-out lock.
 *
 * A subscriber is disconnected when it stops reading while the ring fills past what it was last given
 * ([fellBehindRing]) or its queue passes the outcome hard cap; it replays with `since_seq` on reconnect.
 */
internal class HydrationEventStream(
    private val runId: String,
    private val onSequenced: (HydrationEvent, String) -> Unit,
) {
    /** An event with its stream number and pushed line. */
    private class Sequenced(val seq: Long, val event: HydrationEvent, val line: String)

    // Numbering, ring and fan-out share one lock, so a replaying subscribe neither misses nor doubles an event.
    private val fanOutLock = Any()
    private var lastSeq = 0L
    private val replayRing = ArrayDeque<Sequenced>()

    // Highest seq of a replayable event that left the ring.
    private var replayFloor = 0L

    private data class Subscriber(
        val queue: SubscriberQueue<Sequenced>,
        val job: Job,
        // Completed once the subscribe reply is written, so the stream cannot overtake it. A plain subscribe starts
        // completed.
        val startGate: CompletableDeferred<Unit>,
    )

    private val subscribers = ConcurrentHashMap<String, Subscriber>()
    private var subscriberScope: CoroutineScope? = null
    private var subscriberWriter: (suspend (String, String) -> Boolean)? = null
    private var closeConnection: (String) -> Unit = {}

    fun hasSubscribers(): Boolean = subscribers.isNotEmpty()

    fun isSubscribed(connectionId: String): Boolean = subscribers.containsKey(connectionId)

    /** The scope of the writers and the line writer. */
    fun start(scope: CoroutineScope, writer: suspend (connectionId: String, line: String) -> Boolean) {
        subscriberScope = scope
        subscriberWriter = writer
    }

    /** How the daemon closes a disconnected subscriber; unset, it is only dropped. */
    fun onSubscriberDisconnected(closeConnection: (connectionId: String) -> Unit) {
        this.closeConnection = closeConnection
    }

    /**
     * Never suspends: on overflow the oldest unsent non-terminal event is dropped and counted.
     */
    fun dispatch(event: HydrationEvent) {
        val overflowed = ArrayList<Pair<String, Subscriber>>()
        synchronized(fanOutLock) {
            val seq = ++lastSeq
            val sequenced = Sequenced(seq, event, serialiseHydrationEvent(event, seq))
            onSequenced(event, sequenced.line)
            if (event.isReplayable()) {
                replayRing.addLast(sequenced)
                if (replayRing.size > HydrationIpcHandler.REPLAY_CAPACITY) replayFloor = replayRing.removeFirst().seq
            }
            for ((id, sub) in subscribers) {
                if (sub.queue.offer(sequenced) || fellBehindRing(sub)) overflowed.add(id to sub)
            }
        }
        // Outside the lock, never waiting on a socket.
        for ((id, sub) in overflowed) disconnect(id, sub)
    }

    // Disconnects while the ring still holds all the subscriber missed.
    private fun fellBehindRing(sub: Subscriber): Boolean =
        sub.startGate.isCompleted &&
            replayRing.size >= HydrationIpcHandler.REPLAY_CAPACITY - HydrationIpcHandler.SUBSCRIBER_REPLAY_HEADROOM &&
            sub.queue.notReadingBefore(replayRing[HydrationIpcHandler.SUBSCRIBER_REPLAY_HEADROOM].seq)

    private fun disconnect(connectionId: String, sub: Subscriber) {
        if (!subscribers.remove(connectionId, sub)) return // already gone or replaced by a repeat subscribe
        sub.job.cancel()
        sub.queue.close()
        closeConnection(connectionId)
    }

    /** Idempotent. */
    fun remove(connectionId: String) {
        val sub = subscribers.remove(connectionId) ?: return
        sub.job.cancel()
        sub.queue.close()
    }

    /**
     * The subscribe reply is on the wire: a subscriber holding a replay may start. No-op otherwise.
     */
    fun onReplyWritten(connectionId: String) {
        subscribers[connectionId]?.startGate?.complete(Unit)
    }

    /**
     * With [sinceSeq] (read in run [clientRunId]) the queue starts with the ring's events after it; `replay` is
     * `complete`, or `gap` when some are gone or the number is from another run.
     */
    fun subscribe(connectionId: String, sinceSeq: Long?, clientRunId: String?): String =
        synchronized(fanOutLock) {
            val tail = lastSeq
            var replayState: String? = null
            var replay: List<Sequenced> = emptyList()
            if (sinceSeq != null) {
                val sameRun = clientRunId == runId && sinceSeq <= tail
                val from = if (sameRun) sinceSeq else 0L
                replay = replayRing.filter { it.seq > from }
                replayState = if (sameRun && sinceSeq >= replayFloor) "complete" else "gap"
            }
            register(connectionId, replay, if (sinceSeq != null && replayState != null && sinceSeq <= tail) sinceSeq else tail)
            SubscribedReply(tailSeq = tail, runId = runId, replay = replayState).encode()
        }

    private fun register(connectionId: String, replay: List<Sequenced>, startedAfterSeq: Long) {
        val scope = subscriberScope ?: return // not started: no pipeline
        val writer = subscriberWriter ?: return
        // A repeat subscribe: the old writer goes first, never two on one connection.
        subscribers.remove(connectionId)?.let { it.job.cancel(); it.queue.close() }
        val queue =
            SubscriberQueue(
                replay,
                HydrationIpcHandler.SUBSCRIBER_QUEUE_CAPACITY,
                HydrationIpcHandler.SUBSCRIBER_TERMINAL_HARD_CAP,
                { it.event.isTerminalForSubscriber() },
            ) { it.seq }
        queue.lastPolledSeq = startedAfterSeq
        val startGate =
            if (replay.isEmpty()) CompletableDeferred(Unit).apply { complete(Unit) } else CompletableDeferred()
        val job = scope.launch {
            try {
                // Events dispatched meanwhile are queued and follow the replay in order.
                startGate.await()
                while (true) {
                    val event = queue.poll()
                    if (event == null) {
                        // Empty: wait; a closed wake channel ends the writer.
                        if (queue.wake.receiveCatching().isClosed) break
                        continue
                    }
                    val lost = queue.dropped.getAndSet(0)
                    if (lost > 0) {
                        val ok = writer(connectionId, LostEvent(sinceLast = lost.toLong()).encode())
                        if (!ok) break
                    }
                    val ok = writer(connectionId, event.line)
                    if (!ok) break
                }
            } finally {
                // Only this subscription's entry: a repeat subscribe may already have registered a new one.
                subscribers.computeIfPresent(connectionId) { _, current -> if (current.queue === queue) null else current }
                queue.close()
            }
        }
        subscribers[connectionId] = Subscriber(queue, job, startGate)
    }

    private companion object {
        // Progress is superseded, so not replayed; an upload's slot start is kept, no later line says it.
        fun HydrationEvent.isReplayable(): Boolean =
            when (this) {
                is HydrationEvent.Uploading -> slotStart
                is HydrationEvent.Downloading -> false
                else -> true
            }
    }
}

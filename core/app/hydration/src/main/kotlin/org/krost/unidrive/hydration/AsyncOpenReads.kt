package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.QueuedReply
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.coroutines.coroutineContext

/**
 * `hydration.open_read` with `"async":true`: answered at once, the read runs on the daemon's scope and its outcome is
 * the handle's `completed` event, so one connection can carry many waiting reads. It runs as the requesting
 * connection's: its handle, `close_read` and a connection close behave as for a synchronous read.
 *
 * Exactly one `completed` goes out per async read. The read runs under an [AsyncReadTag], so the engine's own
 * completeds carry it ([StampingEvents]) and [intercept] holds them back; another read's of the same handle id passes.
 * The read's outcome is sent through [Hydration.emitInOrder], after every event the read sent. If it has not reached
 * the fan-out after [deliveryTimeoutMs], or the coroutine was cancelled while waiting, it is handed out directly and the
 * read forgotten, so its handle id and connection are not held; the collector's late copy is swallowed.
 */
internal class AsyncOpenReads(
    private val hydration: Hydration,
    private val deliveryTimeoutMs: Long = DELIVERY_TIMEOUT_MS,
    // Fan-out to the subscribers, past the interception.
    private val fanOut: (HydrationEvent) -> Unit,
) {
    private class Pending(val connectionId: String, val handleId: String, val path: String, val stream: Boolean) {
        val key = keyOf(connectionId, handleId)

        // Published by the coroutine before it reads the cancel flag (see [run]).
        @Volatile var job: Job? = null

        // Set by cancel, close_read and a closing connection.
        @Volatile var cancelled = false

        @Volatile var connectionClosed = false

        // Sent in place of the engine's own completed (guarded by this).
        var final: HydrationEvent.Completed? = null
        val delivered = CompletableDeferred<Unit>()
    }

    private val pending = ConcurrentHashMap<String, Pending>()

    /** Test seam at named points of the worker and a cancel ("worker:before-decision", "worker:after-decision", "cancel:before-lock"). */
    @Volatile internal var gate: ((String) -> Unit)? = null

    /** Null (never started) refuses async reads. */
    @Volatile var scope: CoroutineScope? = null

    /** `queued`, `busy` for a pending read of the handle id on the connection, `unsupported` unstarted. */
    @OptIn(DelicateCoroutinesApi::class) // CoroutineStart.ATOMIC, as HydrationImpl does
    fun start(connectionId: String, handleId: String, path: String, stream: Boolean = false): String {
        val scope = scope ?: return ErrorReply(error = "unsupported").encode()
        val p = Pending(connectionId, handleId, path, stream)
        if (pending.putIfAbsent(p.key, p) != null) return ErrorReply(error = "busy").encode()
        // ATOMIC: the body runs even when a cancel comes first, so every read ends with its completed.
        scope.launch(start = CoroutineStart.ATOMIC) { run(p) }
        return QueuedReply(handleId = handleId, path = path).encode()
    }

    @Suppress("TooGenericExceptionCaught") // whatever escapes openForRead ends the read as a failure, never the daemon's scope
    private suspend fun run(p: Pending) {
        // Job published before the flag is read, and [cancel] sets the flag before reading the job (both volatile), so no
        // window loses a cancel.
        p.job = currentCoroutineContext().job
        val result =
            try {
                if (p.cancelled) {
                    OpenResult.Failed(HydrationError.Cancelled)
                } else {
                    // Marks the engine's completeds as this read's.
                    withContext(AsyncReadTag(p) + (if (p.stream) StreamedRead() else EmptyCoroutineContext)) { hydration.openForRead(p.connectionId, p.handleId, p.path) }
                }
            } catch (e: CancellationException) {
                // A daemon stop sends no outcome, as for a synchronous read.
                if (!p.cancelled) {
                    pending.remove(p.key, p)
                    throw e
                }
                OpenResult.Failed(HydrationError.Cancelled)
            } catch (e: Exception) {
                // Nothing may reach the daemon's scope.
                OpenResult.Failed(HydrationError.Generic(e.message ?: "open_read failed"))
            }
        val final =
            withContext(NonCancellable) {
                gate?.invoke("worker:before-decision")
                // Cancel and completion compete under p's lock: the first wins, and a cancel-won read closes any handle it opened.
                var closeHandle = false
                val final =
                    synchronized(p) {
                        val cancelled = p.cancelled
                        closeHandle = cancelled && result is OpenResult.Ok
                        val served = (result as? OpenResult.Ok)?.takeUnless { cancelled }
                        val error = if (served != null) null else (result as? OpenResult.Failed)?.error?.takeUnless { cancelled } ?: HydrationError.Cancelled
                        HydrationEvent.Completed(p.path, p.handleId, HydrationEvent.Completed.Direction.DOWNLOAD, ok = served != null, error = error, served = served, readTag = p)
                            .also { p.final = it }
                    }
                // A cancelled or disconnected read keeps no handle.
                if (closeHandle) hydration.closeReadHandle(p.connectionId, p.handleId)
                if (p.connectionClosed) hydration.onConnectionClosed(p.connectionId)
                gate?.invoke("worker:after-decision")
                final
            }
        try {
            // Bounded: a stalled collector must not hold this coroutine or a daemon stop.
            val ordered = withContext(NonCancellable) { withTimeoutOrNull(deliveryTimeoutMs) { hydration.emitInOrder(final) } }
            if (ordered == false) {
                intercept(final)
            } else if (ordered == true) {
                // A client cancel cancels this coroutine; the outcome still goes out in flow order, so this wait is bounded
                // but not cancellable. A daemon stop keeps the direct hand-out below.
                val awaitDelivery: suspend () -> Unit = { withTimeoutOrNull(deliveryTimeoutMs) { p.delivered.await() } }
                if (p.cancelled) withContext(NonCancellable) { awaitDelivery() } else awaitDelivery()
            }
        } finally {
            // Not seen at the fan-out: hand it out here and forget the read.
            if (pending.remove(p.key, p)) fanOut(final)
        }
    }

    /**
     * True when the event was taken here: a download completed tagged by a pending read.
     */
    fun intercept(event: HydrationEvent): Boolean {
        if (event !is HydrationEvent.Completed || event.direction != HydrationEvent.Completed.Direction.DOWNLOAD) return false
        // Another read's completed of the same handle id passes.
        val p = event.readTag as? Pending ?: return false
        synchronized(p) {
            if (event !== p.final) return true // the engine's own, replaced by the read's outcome
            if (!pending.remove(p.key, p)) return true // already handed out by [run]
        }
        fanOut(event)
        p.delivered.complete(Unit)
        return true
    }

    /** hydration.cancel: the pending reads of [path], or only [handleId]'s. True when one was pending. */
    fun cancel(path: String, handleId: String?): Boolean {
        val targets = pending.values.filter { it.path == path && (handleId == null || it.handleId == handleId) }
        return targets.count { cancel(it) } > 0
    }

    /** close_read / close_handle of a pending read. */
    fun cancelHandle(connectionId: String, handleId: String): Boolean = pending[keyOf(connectionId, handleId)]?.let { cancel(it) } ?: false

    /** As a synchronous read's wait ends ([Hydration.onConnectionClosed]). */
    fun connectionClosed(connectionId: String) {
        pending.values.filter { it.connectionId == connectionId }.forEach {
            it.connectionClosed = true
            cancel(it)
        }
    }

    /** True while the connection has a read pending. */
    fun holds(connectionId: String): Boolean = pending.values.any { it.connectionId == connectionId }

    private fun cancel(p: Pending): Boolean {
        gate?.invoke("cancel:before-lock")
        synchronized(p) {
            if (p.final != null) return false
            p.cancelled = true
        }
        p.job?.cancel()
        return true
    }

    companion object {
        /** From [Hydration.emitInOrder] to the fan-out before direct hand-out. */
        const val DELIVERY_TIMEOUT_MS = 30_000L

        private fun keyOf(connectionId: String, handleId: String) = "$connectionId\u0000$handleId"
    }
}

/** Coroutine-context mark of an async read, copied onto its download completed. */
internal class AsyncReadTag(val owner: Any) : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<AsyncReadTag>
}

/** [HydrationImpl]'s event bus; stamps `readTag`. */
internal class StampingEvents {
    val flow = MutableSharedFlow<HydrationEvent>(extraBufferCapacity = 64)

    suspend fun emit(event: HydrationEvent) = flow.emit(stamp(event))

    fun tryEmit(event: HydrationEvent): Boolean = flow.tryEmit(event)

    private suspend fun stamp(event: HydrationEvent): HydrationEvent {
        if (event !is HydrationEvent.Completed || event.readTag != null || event.direction != HydrationEvent.Completed.Direction.DOWNLOAD) return event
        val tag = coroutineContext[AsyncReadTag] ?: return event
        return event.copy(readTag = tag.owner)
    }
}

/**
 * The refusal of an `open_read`'s flags, or null. `stream` without `"async":true` is refused: a synchronous reply has no
 * early event to carry the staging file.
 */
internal fun HydrationRequest.openReadFlagError(): String? =
    when {
        has("async") && bool("async") == null -> "invalid_async"
        has("stream") && (bool("stream") == null || (bool("stream") == true && bool("async") != true)) -> "invalid_stream"
        else -> null
    }

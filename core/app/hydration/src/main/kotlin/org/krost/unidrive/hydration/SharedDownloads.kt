package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext

/**
 * One download per path, shared by every read and hydrate waiting for it.
 *
 * A wait ends when the download ends (result or failure to every waiter), or the waiter is cancelled ([cancel],
 * [cancelConnection], or its coroutine). The last one to leave a running download cancels it, so the bytes stop and the
 * staging file goes.
 *
 * It runs as a child of [parent] (cancelled by a daemon stop), with the dispatcher and log context of its starter. Its
 * failure goes to the waiters, never to [parent].
 */
internal class SharedDownloads<T>(
    private val parent: Job?,
    // A download finishing after its last waiter left hands its result here once, to end what it stands for.
    private val onUnclaimed: (T) -> Unit = {},
) {
    /** A caller: its connection and, for an `open_read`, its handle id. */
    class Waiter(
        val connectionId: String?,
        val handleId: String?,
    ) {
        internal val cancelled = CompletableDeferred<Unit>()
    }

    sealed interface Outcome<out T> {
        data class Done<T>(
            val value: T,
        ) : Outcome<T>

        /** Cancelled before the download ended. */
        data object Cancelled : Outcome<Nothing>
    }

    private class Download<T>(
        val job: Deferred<Result<T>>,
        val produced: AtomicReference<T?>,
    ) {
        // The last waiter left without the result.
        @Volatile var abandoned = false

        // Guarded by the enclosing SharedDownloads' monitor.
        val waiters = LinkedHashSet<Waiter>()
    }

    private val downloads = HashMap<String, Download<T>>()

    /** Callers waiting for [path]. */
    @Synchronized
    fun waiterCount(path: String): Int = downloads[path]?.waiters?.size ?: 0

    /**
     * Joins the running download or starts [download]. A failure is thrown. The last cancelled waiter waits briefly for
     * the download to end, so its answer comes after the partial bytes are gone.
     */
    suspend fun await(
        path: String,
        waiter: Waiter,
        download: suspend () -> T,
    ): Outcome<T> {
        // Without the job: dispatcher and MDC go with the download.
        val callerContext = currentCoroutineContext().minusKey(Job)
        val shared =
            synchronized(this) {
                val running = downloads[path]?.takeIf { !it.job.isCompleted }
                val joined = running ?: start(callerContext, download).also { downloads[path] = it }
                joined.also { it.waiters += waiter }
            }
        shared.job.start()
        var abandoned: Job? = null
        var outcome: Outcome<T>? = null
        try {
            outcome =
                select {
                    shared.job.onAwait {
                        // Taking the result claims it, so a later leaver does not hand it to [onUnclaimed].
                        shared.produced.getAndSet(null)
                        Outcome.Done(it.getOrThrow())
                    }
                    waiter.cancelled.onAwait { Outcome.Cancelled }
                }
        } finally {
            abandoned = leave(path, shared, waiter)
            // A finished download nobody took; one finishing while it unwinds hands it over itself (see start).
            if (outcome !is Outcome.Done && shared.abandoned) shared.produced.getAndSet(null)?.let(onUnclaimed)
        }
        if (outcome is Outcome.Cancelled) abandoned?.let { withTimeoutOrNull(ABANDONED_DOWNLOAD_WAIT_MS) { it.join() } }
        return outcome!!
    }

    // Lazy: started outside the monitor. runCatching: a failed child would cancel the parent scope and every upload.
    private fun start(
        callerContext: CoroutineContext,
        download: suspend () -> T,
    ): Download<T> {
        // gkrost/unidrive-cli#438 finding 8: a parent that has ended (the daemon is stopping) refuses the download: started
        // Without this check a stopped parent would leave a root coroutine writing state.db after its close.
        check(parent?.isActive != false) { "the daemon is stopping" }
        val context = callerContext + (parent ?: EmptyCoroutineContext)
        val produced = AtomicReference<T?>()
        val holder = arrayOfNulls<Download<T>>(1)
        val job =
            CoroutineScope(context).async(start = CoroutineStart.LAZY) {
                runCatching { download() }.also { result ->
                    result.getOrNull()?.let { produced.set(it) }
                    if (holder[0]?.abandoned == true) produced.getAndSet(null)?.let(onUnclaimed)
                }
            }
        return Download(job, produced).also { holder[0] = it }
    }

    // The last waiter of a running download cancels it.
    @Synchronized
    private fun leave(
        path: String,
        shared: Download<T>,
        waiter: Waiter,
    ): Job? {
        shared.waiters -= waiter
        if (shared.waiters.isNotEmpty()) return null
        if (downloads[path] === shared) downloads.remove(path)
        shared.abandoned = true
        if (shared.job.isCompleted) return null
        shared.job.cancel()
        return shared.job
    }

    /** All waits on [path], or only [handleId]'s. */
    fun cancel(
        path: String,
        handleId: String? = null,
    ): Boolean {
        val targets = synchronized(this) { downloads[path]?.waiters?.filter { handleId == null || it.handleId == handleId }.orEmpty() }
        return targets.count { it.cancelled.complete(Unit) } > 0
    }

    /** Every wait of a closed connection. */
    fun cancelConnection(connectionId: String): Boolean {
        val targets = synchronized(this) { downloads.values.flatMap { d -> d.waiters.filter { it.connectionId == connectionId } } }
        return targets.count { it.cancelled.complete(Unit) } > 0
    }

    private companion object {
        // A provider call ends at its next suspension.
        const val ABANDONED_DOWNLOAD_WAIT_MS = 5_000L
    }
}

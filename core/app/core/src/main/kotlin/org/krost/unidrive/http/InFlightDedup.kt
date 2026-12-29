package org.krost.unidrive.http

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withTimeout
import java.net.SocketTimeoutException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference

/**
 * Folds concurrent loads for one key: the first caller's loader runs, later callers await the same `Deferred`. Not a
 * cache: the entry is removed when the load completes, failure included.
 * - The deferred is `LAZY` and a child of the winner's scope: cancelling the winner cancels the load, and an active
 *   joiner then takes the key again. Cancelling a joiner never touches the load.
 * - A joiner fails with [SocketTimeoutException] after [joinPatienceMs]; the load runs on for the others. The winner's
 *   wait is bounded by its loader's timeouts.
 * - Keys must be collision-free (e.g. `"<provider>:<operation>:<argument>"`): two operations sharing a key would swap
 *   return values.
 */
class InFlightDedup<K : Any, V>(
    private val joinPatienceMs: Long = DEFAULT_JOIN_PATIENCE_MS,
) {
    companion object {
        /** Generous: a paged listing may run long; this only frees joiners from a hang. */
        const val DEFAULT_JOIN_PATIENCE_MS: Long = 300_000L
    }

    private object SharedLoadCancelled

    private data class Entry<V>(
        val deferred: Deferred<V>,
        val priority: Priority.Promotable,
    )

    private val inFlight = ConcurrentHashMap<K, Entry<V>>()

    suspend fun load(
        key: K,
        loader: suspend () -> V,
    ): V = load(key, Priority.Background, loader)

    /**
     * [load] with a priority. A later, higher-priority caller promotes the in-flight entry (never demotes); the loader sees
     * it at the next [HttpRetryBudget.awaitSlot] through [Priority.Promotable].
     */
    suspend fun load(
        key: K,
        priority: Priority,
        loader: suspend () -> V,
    ): V {
        while (true) {
            val result = loadOnce(key, priority, loader)
            if (result !== SharedLoadCancelled) {
                @Suppress("UNCHECKED_CAST")
                return result as V
            }
        }
    }

    // Returns [SharedLoadCancelled] when the joined load's starter was cancelled: this joiner is still active and takes the
    // key again.
    private suspend fun loadOnce(
        key: K,
        priority: Priority,
        loader: suspend () -> V,
    ): Any? =
        coroutineScope {
            inFlight[key]?.let { entry ->
                promote(entry.priority, priority)
                return@coroutineScope join(key, entry)
            }

            // LAZY, so the loser leaks no started coroutine.
            val sharedPriority = Priority.Promotable(AtomicReference(priority))
            val deferred =
                async(
                    context = sharedPriority,
                    start = CoroutineStart.LAZY,
                ) {
                    loader()
                }
            val entry = Entry(deferred, sharedPriority)
            val winner = inFlight.putIfAbsent(key, entry) ?: entry
            if (winner !== entry) {
                // Lost the race: an unstarted LAZY child never finishes and would keep the scope from returning.
                deferred.cancel()
                promote(winner.priority, priority)
                return@coroutineScope join(key, winner)
            }
            try {
                // No patience here: a timeout would cancel the shared load for every joiner.
                winner.deferred.await()
            } finally {
                // Conditional: a later load() may already have installed a new entry.
                inFlight.remove(key, winner)
            }
        }

    // The load is a child of the starter's scope, so its cancellation arrives as a CancellationException that is not ours.
    // On timeout the entry stays and the load runs on; a [SocketTimeoutException] is a failure callers already handle.
    private suspend fun join(
        key: K,
        entry: Entry<V>,
    ): Any? =
        try {
            withTimeout(joinPatienceMs) { entry.deferred.await() }
        } catch (_: TimeoutCancellationException) {
            // withTimeout's own timeout leaves this coroutine active; an outer cancellation does not.
            currentCoroutineContext().ensureActive()
            throw SocketTimeoutException(
                "the in-flight load this caller joined did not complete in $joinPatienceMs ms; " +
                    "the joiner gave up, the shared load keeps running (gkrost/unidrive-cli#74)",
            )
        } catch (_: CancellationException) {
            // Our own cancellation propagates; the starter's does not.
            currentCoroutineContext().ensureActive()
            inFlight.remove(key, entry)
            SharedLoadCancelled
        }

    /** For tests. */
    internal fun inFlightCount(): Int = inFlight.size

    private fun promote(
        lane: Priority.Promotable,
        candidate: Priority,
    ) {
        // Monotonic: a Background candidate never demotes a Foreground entry.
        if (candidate.resolve() != Priority.Foreground) return
        while (true) {
            val cur = lane.ref.get()
            if (cur.resolve() == Priority.Foreground) break
            if (lane.ref.compareAndSet(cur, Priority.Foreground)) break
        }
        lane.promoted.complete(Unit)
    }
}

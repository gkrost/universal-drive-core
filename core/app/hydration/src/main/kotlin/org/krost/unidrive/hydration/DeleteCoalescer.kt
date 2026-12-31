package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import org.krost.unidrive.DeleteRequest

/**
 * Coalesces the mount's deletes by id: those arriving while earlier provider calls run share one call ([flush], at most
 * [maxBatch]). Each caller still waits for its own item's answer. Nothing is deferred past the caller's return or queued
 * durably, so a crash loses no acknowledged delete. No timer: a batch goes as soon as one of [maxInFlight] calls is
 * free, so a lone delete goes at once.
 *
 * The first caller sends its batch under [NonCancellable] so it cannot strand the others; once committed, a caller
 * finishes its local work before propagating cancellation.
 */
internal class DeleteCoalescer(
    private val flush: suspend (List<DeleteRequest>) -> List<Throwable?>,
    private val maxBatch: Int = MAX_BATCH,
    maxInFlight: Int = MAX_IN_FLIGHT,
) {
    private val calls = Semaphore(maxInFlight)
    private val lock = Mutex()
    private var open: Batch? = null

    private class Request(val item: DeleteRequest, val caller: Job?) {
        val answer = CompletableDeferred<Throwable?>()
        var dispatched = false // guarded by lock
    }

    private class Batch {
        val requests = ArrayList<Request>()
    }

    suspend fun delete(
        item: DeleteRequest,
        complete: suspend (Throwable?) -> Unit = { error -> if (error != null) throw error },
    ) {
        val caller = currentCoroutineContext()
        val request = Request(item, caller[Job])
        val (batch, leads) =
            lock.withLock {
                caller.ensureActive()
                val batch = open?.takeIf { it.requests.size < maxBatch } ?: Batch().also { open = it }
                batch.requests += request
                batch to (batch.requests.size == 1)
            }
        if (leads) send(batch)
        try {
            val answer = awaitAnswer(request)
            withContext(NonCancellable) { complete(answer) }
        } finally {
            caller.ensureActive()
        }
    }

    private suspend fun awaitAnswer(request: Request): Throwable? =
        try {
            request.answer.await()
        } catch (e: CancellationException) {
            withContext(NonCancellable) {
                if (!lock.withLock { request.dispatched }) throw e
                request.answer.await()
            }
        }

    private suspend fun send(batch: Batch) {
        withContext(NonCancellable) {
            calls.withPermit {
                // Sealed: a later delete opens the next batch.
                val requests =
                    lock.withLock {
                        if (open === batch) open = null
                        batch.requests.filter { it.caller?.isActive != false }.onEach { it.dispatched = true }
                    }
                if (requests.isEmpty()) return@withPermit
                val answers = runCatching {
                    flush(requests.map { it.item }).also {
                        check(it.size == requests.size) { "delete batch returned the wrong number of answers" }
                    }
                }.getOrElse { error -> List(requests.size) { error } }
                requests.forEachIndexed { index, request -> request.answer.complete(answers[index]) }
            }
        }
    }

    companion object {
        /** Internxt's server cap of `POST /storage/trash/add`. */
        const val MAX_BATCH = 50

        /** While a batch waits for one, the next fills. */
        const val MAX_IN_FLIGHT = 2
    }
}

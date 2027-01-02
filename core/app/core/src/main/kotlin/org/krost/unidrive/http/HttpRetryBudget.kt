package org.krost.unidrive.http

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentLinkedDeque
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.coroutineContext

/**
 * Per-client throttle coordinator (circuit breaker, concurrency halving, adaptive token bucket, priority lanes).
 * Default clock is monotonic so wall-clock steps do not stretch or shrink an open circuit.
 */
// LongParameterList: every knob is a distinct tuning parameter and call sites pass named arguments.
class HttpRetryBudget @Suppress("LongParameterList") constructor(
    private val maxConcurrency: Int,
    // Floored at 1 background permit so halving never starves the poll.
    private val reservedForUserSlots: Int = 0,
    stormThreshold: Int = 4,
    private val stormWindowMs: Long = 20_000L,
    private val stormBackoffFactor: Double = 1.2,
    private val minSpacingMs: Long = 200L,
    private val stormSpacingMs: Long = 500L,
    private val noThrottleWindowMs: Long = 60_000L,
    private val postStormRecoveryMs: Long = 30_000L,
    private val recoveryCleanIntervalMs: Long = 5L * 60 * 1000,
    private val clock: () -> Long = { System.nanoTime() / 1_000_000 },
) {
    private val log = LoggerFactory.getLogger(HttpRetryBudget::class.java)

    private val stormThreshold: Int = minOf(stormThreshold, maxConcurrency).coerceAtLeast(1)

    private val recentThrottles = ConcurrentLinkedDeque<Long>()
    private val lastRetryAfterInWindowMs = AtomicLong(0)
    // NOT_OPENED instead of 0: System.nanoTime has no fixed origin.
    private val globalResumeAfter = AtomicLong(NOT_OPENED)
    private val concurrency = AtomicInteger(maxConcurrency)

    private val ioRetryCount = AtomicInteger(0)

    private val nextAllowedStart = AtomicLong(Long.MIN_VALUE / 2)

    // Long.MIN_VALUE avoids colliding with a test clock starting at t=0.
    private val lastThrottleEventMs = AtomicLong(Long.MIN_VALUE)
    private val lastRecoveryAtMs = AtomicLong(Long.MIN_VALUE)
    private val lastHalvingAtMs = AtomicLong(Long.MIN_VALUE)

    private val lastForegroundAdmissionMs = AtomicLong(Long.MIN_VALUE)
    private val yieldWindowMs: Long = minSpacingMs

    // Mutated under [permitLock]; [freeSlots] reads lock-free.
    private val permitsHeld = AtomicInteger(0)

    private val permitLock = Any()
    private val foregroundWaiters = ArrayDeque<PermitWaiter>()
    private val backgroundWaiters = ArrayDeque<PermitWaiter>()

    private class PermitWaiter(val isForeground: () -> Boolean) {
        val granted = CompletableDeferred<Unit>()

        // Tells "granted, then cancelled" from "still queued".
        var admitted = false
    }

    fun currentConcurrency(): Int = concurrency.get()

    /** Free permits; 0 while a shrunk bound is over-held. */
    fun freeSlots(): Int = (concurrency.get() - permitsHeld.get()).coerceAtLeast(0)

    /** Slots reserved from background callers; 0 at storm floor. */
    val reservedSlots: Int
        get() = concurrency.get().let { it - maxOf(1, it - reservedForUserSlots) }.coerceAtLeast(0)

    /**
     * Runs [block] holding one permit (FIFO per lane, foreground preferred). Take the permit before [awaitSlot];
     * never acquire a second permit on the same budget while holding one.
     */
    suspend fun <T> withPermit(block: suspend () -> T): T {
        val priority = coroutineContext[Priority] ?: Priority.Background
        val waiter = PermitWaiter(isForeground = { priority.resolve() == Priority.Foreground })
        synchronized(permitLock) {
            if (waiter.isForeground()) foregroundWaiters.addLast(waiter) else backgroundWaiters.addLast(waiter)
            admitLocked()
        }
        val promotion = (priority as? Priority.Promotable)?.promoted?.invokeOnCompletion { synchronized(permitLock) { admitLocked() } }
        try {
            waiter.granted.await()
        } catch (e: CancellationException) {
            synchronized(permitLock) {
                val stillQueued = foregroundWaiters.remove(waiter) || backgroundWaiters.remove(waiter)
                if (!stillQueued && waiter.admitted) permitsHeld.decrementAndGet()
                admitLocked()
            }
            throw e
        } finally {
            promotion?.dispose()
        }
        try {
            return block()
        } finally {
            synchronized(permitLock) {
                permitsHeld.decrementAndGet()
                admitLocked()
            }
        }
    }

    private fun admitLocked() {
        promoteLaneFlipsLocked()
        while (true) {
            val foreground = foregroundWaiters.isNotEmpty()
            val waiters = if (foreground) foregroundWaiters else backgroundWaiters
            if (waiters.isEmpty()) return
            val bound = if (foreground) concurrency.get() else maxOf(1, concurrency.get() - reservedForUserSlots)
            if (permitsHeld.get() >= bound) return
            val next = waiters.removeFirst()
            next.admitted = true
            permitsHeld.incrementAndGet()
            next.granted.complete(Unit)
        }
    }

    private fun promoteLaneFlipsLocked() {
        if (backgroundWaiters.isEmpty()) return
        var flipped = false
        val stillBackground = ArrayDeque<PermitWaiter>()
        for (waiter in backgroundWaiters) {
            if (waiter.isForeground()) {
                foregroundWaiters.addLast(waiter)
                flipped = true
            } else {
                stillBackground.addLast(waiter)
            }
        }
        if (flipped) {
            backgroundWaiters.clear()
            backgroundWaiters.addAll(stillBackground)
        }
    }

    /** Until when new starts pause, in the budget's clock domain; 0 if the circuit never opened. */
    fun resumeAfterEpochMs(): Long = globalResumeAfter.get().let { if (it == NOT_OPENED) 0L else it }

    /** [retryAfterMs] is the server's hint (`Retry-After` header or body). */
    fun recordThrottle(retryAfterMs: Long) {
        val now = clock()
        lastThrottleEventMs.set(now)
        recentThrottles.addLast(now)
        pruneOldThrottles(now)
        lastRetryAfterInWindowMs.updateAndGet { maxOf(it, retryAfterMs) }

        if (recentThrottles.size >= stormThreshold) {
            val hint = lastRetryAfterInWindowMs.get().coerceAtLeast(minSpacingMs)
            // Capped at [noThrottleWindowMs]: a parsed hint of up to one hour times the factor could pause every start for longer.
            // A server that meant more sees traffic back sooner, and the next storm halves again.
            val uncappedBackoffMs = (hint * stormBackoffFactor).toLong()
            val backoffMs = minOf(uncappedBackoffMs, noThrottleWindowMs)
            // A storm is one cut: halve again only [stormWindowMs] after the last one.
            val lastCut = lastHalvingAtMs.get()
            val cut = (lastCut == Long.MIN_VALUE || now - lastCut >= stormWindowMs) && lastHalvingAtMs.compareAndSet(lastCut, now)
            val previous = concurrency.get()
            val reduced = if (cut) concurrency.updateAndGet { current -> maxOf(1, current / 2) } else previous
            globalResumeAfter.updateAndGet { maxOf(it, now + backoffMs) }
            log.warn(
                "UD-232 throttle storm: {} × 429/503 in {}ms — pausing new requests {}ms{}, " +
                    "concurrency {}→{}",
                recentThrottles.size,
                stormWindowMs,
                backoffMs,
                if (backoffMs < uncappedBackoffMs) " (Retry-After hint ${hint}ms × $stormBackoffFactor clipped to the ${noThrottleWindowMs}ms cap)" else "",
                previous,
                reduced,
            )
        }
    }

    /** Call on every 2xx so concurrency recovers after a quiet period. */
    fun recordSuccess() {
        val now = clock()
        val lastEvent = maxOf(lastThrottleEventMs.get(), lastRecoveryAtMs.get())
        if (lastEvent == Long.MIN_VALUE) return // no storm yet, nothing to recover
        if (now - lastEvent < recoveryCleanIntervalMs) return
        val current = concurrency.get()
        if (current >= maxConcurrency) return
        if (concurrency.compareAndSet(current, current + 1)) {
            lastRecoveryAtMs.set(now)
            log.info("UD-232 throttle recovery: concurrency {}→{}", current, current + 1)
            // A restored permit may admit a parked waiter; a halving never does.
            synchronized(permitLock) { admitLocked() }
        }
    }

    /**
     * Blocks until the circuit is closed and the bucket admits; call right before a request. The lane is the coroutine
     * context's [Priority] (default background).
     */
    suspend fun awaitSlot() {
        awaitSlot(currentPriority())
    }

    /**
     * [awaitSlot] for an explicit [priority], re-resolved on every iteration so a promoted waiter leaves the background
     * lane at once. Spacing applies to both lanes.
     */
    suspend fun awaitSlot(priority: Priority) {
        // 1. Circuit breaker.
        while (true) {
            val resumeAt = globalResumeAfter.get()
            if (resumeAt == NOT_OPENED) break
            val now = clock()
            val circuitWait = resumeAt - now
            if (circuitWait <= 0) break
            delay(circuitWait)
        }
        // 2. Priority lanes.
        while (priority.resolve() == Priority.Background) {
            val lastFg = lastForegroundAdmissionMs.get()
            val now = clock()
            if (lastFg == Long.MIN_VALUE) break
            val sinceFg = now - lastFg
            if (sinceFg >= yieldWindowMs) break
            delay(yieldWindowMs - sinceFg)
        }
        // 3. Token bucket.
        val spacing = currentSpacingMs()
        val myStart =
            nextAllowedStart.updateAndGet { prev ->
                maxOf(prev + spacing, clock())
            }
        val spacingWait = myStart - clock()
        if (spacingWait > 0) delay(spacingWait)
        if (priority.resolve() == Priority.Foreground) {
            lastForegroundAdmissionMs.set(clock())
        }
    }

    /** Zero when no throttle is recent. */
    fun currentSpacingMs(): Long {
        val now = clock()
        val resumeAt = globalResumeAfter.get()
        val lastThrottle = lastThrottleEventMs.get()

        val circuitEverOpened = resumeAt != NOT_OPENED
        val timeSinceResume = now - resumeAt // negative while circuit is open
        if (circuitEverOpened && timeSinceResume < postStormRecoveryMs) {
            return stormSpacingMs
        }

        if (lastThrottle == Long.MIN_VALUE || now - lastThrottle > noThrottleWindowMs) {
            return 0L
        }

        return minSpacingMs
    }

    /** `IOException` retries since process start. */
    fun ioRetryCount(): Int = ioRetryCount.get()

    /** TCP-level failures only; does not touch concurrency. */
    fun recordIoRetry() {
        ioRetryCount.incrementAndGet()
    }

    private fun pruneOldThrottles(now: Long) {
        while (true) {
            val head = recentThrottles.peekFirst() ?: break
            if (now - head <= stormWindowMs) break
            recentThrottles.pollFirst()
        }
        if (recentThrottles.isEmpty()) {
            lastRetryAfterInWindowMs.set(0)
        }
    }

    companion object {
        private const val NOT_OPENED = Long.MIN_VALUE

        /** Token-endpoint statuses that say nothing about the credential (408, 429, 5xx). */
        fun isTransientHttpStatus(status: Int): Boolean = status == 408 || status == 429 || status in 500..599

        /** Narrowly classifies retriable socket/SSL I/O failures; excludes DNS and TLS verification errors. */
        fun isRetriableIoException(e: java.io.IOException): Boolean {
            if (e is java.net.SocketTimeoutException) return true
            // Matched by name so :app:core avoids depending on httpclient5.
            if (e.javaClass.canonicalName == "org.apache.hc.core5.http.ConnectionClosedException") return true
            if (e is java.net.UnknownHostException) return false
            if (e is javax.net.ssl.SSLPeerUnverifiedException) return false
            if (e is javax.net.ssl.SSLHandshakeException) return false
            if (e is java.net.SocketException) return true
            if (e is javax.net.ssl.SSLException) return hasTransientSocketMessage(e.message)
            return false
        }

        /** Like [isRetriableIoException] across the cause chain, also treating DNS and EOF failures as transient for token refresh. */
        fun isTransientTransportFailure(failure: Throwable): Boolean {
            val chain = generateSequence(failure) { it.cause?.takeIf { cause -> cause !== it } }.take(MAX_CAUSE_DEPTH).toList()
            return chain.any { t ->
                t is java.nio.channels.UnresolvedAddressException ||
                    t is java.net.UnknownHostException ||
                    t is java.io.EOFException ||
                    t is io.ktor.client.plugins.HttpRequestTimeoutException ||
                    (t is java.io.IOException && isRetriableIoException(t))
            }
        }

        private const val MAX_CAUSE_DEPTH = 8

        private fun hasTransientSocketMessage(msg: String?): Boolean {
            if (msg == null) return false
            return msg.contains("aborted", ignoreCase = true) ||
                msg.contains("reset", ignoreCase = true) ||
                msg.contains("broken pipe", ignoreCase = true) ||
                msg.contains("premature", ignoreCase = true) ||
                msg.contains("Verbindung wurde", ignoreCase = true)
        }
    }
}

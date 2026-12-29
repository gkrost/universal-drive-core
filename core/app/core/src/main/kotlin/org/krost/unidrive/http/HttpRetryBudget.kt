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
 * Throttle coordinator of one provider HTTP client; instances share no state.
 * ## Retry policy the providers follow
 * Each provider's retry loop decides per status; this class coordinates the throttles they report and classifies
 * transient I/O failures ([isRetriableIoException]).
 * | Class                  | Signal         | Retry? | Wait |
 * |------------------------|----------------|--------|------|
 * | Permanent client error | 4xx except 429 | No     | Fail fast |
 * | Throttle               | 429, 503       | Yes    | `Retry-After` ([parseRetryAfterHeader]) or the body hint, else exponential; each provider caps one wait |
 * | Server error           | 5xx            | Per provider: Internxt 500/502/503/504, S3 500/503, Graph and Dropbox 503 only | Exponential |
 * | Network error          | no status      | Per provider: Internxt's read loop retries; the Graph, Dropbox and S3 send loops do not (a write whose answer was lost may have taken effect) | Exponential, see [isRetriableIoException]; token refresh uses [isTransientTransportFailure], which also counts DNS failure |
 * No client retries a 408 as a throttle. A provider that departs from the table says so where it retries.
 * ## Coordination
 * Per-request retry alone does not brake the global rate: coroutines that all hit 429 resume together into the next
 * storm. Hence:
 *  1. **Circuit breaker.** At least [stormThreshold] throttles (never more than [maxConcurrency]) inside
 *     [stormWindowMs] make [awaitSlot] block new starts for `max(retryAfter) x 1.2`, capped at [noThrottleWindowMs].
 *     Requests already past [awaitSlot] run on.
 *  2. **Concurrency halving.** Each storm halves [currentConcurrency] once (floor 1), not again within
 *     [stormWindowMs]. It is the number of permits [withPermit] hands out; [awaitSlot] alone takes none.
 *  3. **Adaptive token bucket.** [awaitSlot] keeps a minimum gap between starts: 0 ms with no throttle in
 *     [noThrottleWindowMs], [minSpacingMs] after a recent one, [stormSpacingMs] while the circuit is open or within
 *     [postStormRecoveryMs] of closing.
 *  4. **Reserved user slots.** Only [Priority.Foreground] can take [reservedForUserSlots] of the bound (default 0).
 * Every [recoveryCleanIntervalMs] without a throttle restores one permit, up to [maxConcurrency].
 * The default clock is monotonic: a wall-clock step (sleep resume, time sync) must not stretch or shrink an open
 * circuit.
 */
// LongParameterList: every knob is a distinct tuning parameter and every call site passes named arguments.
class HttpRetryBudget @Suppress("LongParameterList") constructor(
    private val maxConcurrency: Int,
    // Floored at 1 permit for the background lane, so a halved bound still leaves the poll one.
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
    // [NOT_OPENED], not 0: System.nanoTime has no fixed origin, so 0 is a real deadline.
    private val globalResumeAfter = AtomicLong(NOT_OPENED)
    private val concurrency = AtomicInteger(maxConcurrency)

    private val ioRetryCount = AtomicInteger(0)

    // Far below any clock reading, so the first awaitSlot waits no minSpacingMs.
    private val nextAllowedStart = AtomicLong(Long.MIN_VALUE / 2)

    // Long.MIN_VALUE for "never": a test clock starting at t=0 must not collide with a real event.
    private val lastThrottleEventMs = AtomicLong(Long.MIN_VALUE)
    private val lastRecoveryAtMs = AtomicLong(Long.MIN_VALUE)
    private val lastHalvingAtMs = AtomicLong(Long.MIN_VALUE)

    // Background callers yield until no foreground slot was claimed within yieldWindowMs: strict priority, a saturated
    // foreground starves background.
    private val lastForegroundAdmissionMs = AtomicLong(Long.MIN_VALUE)
    private val yieldWindowMs: Long = minSpacingMs

    // Mutated only under [permitLock]; [freeSlots] reads it lock-free.
    private val permitsHeld = AtomicInteger(0)

    // FIFO of [withPermit] waiters per lane. A release or restore admits the head directly, so a later arrival never
    // overtakes it.
    private val permitLock = Any()
    private val foregroundWaiters = ArrayDeque<PermitWaiter>()
    private val backgroundWaiters = ArrayDeque<PermitWaiter>()

    // [isForeground] is read live, so a waiter promoted mid-wait joins the foreground queue at the next admission pass.
    private class PermitWaiter(val isForeground: () -> Boolean) {
        val granted = CompletableDeferred<Unit>()

        // Set under [permitLock] on admission: tells "granted, then cancelled" from "still queued".
        var admitted = false
    }

    fun currentConcurrency(): Int = concurrency.get()

    /** Permits [withPermit] could hand out now; 0, never negative, while a shrunk bound is over-held. */
    fun freeSlots(): Int = (concurrency.get() - permitsHeld.get()).coerceAtLeast(0)

    /** The slots of [currentConcurrency] background may not take now; 0 at a storm's floor, where the poll keeps one. */
    // A property, not a function: the class is at its function limit.
    val reservedSlots: Int
        get() = concurrency.get().let { it - maxOf(1, it - reservedForUserSlots) }.coerceAtLeast(0)

    /**
     * Runs [block] holding one of the [currentConcurrency] permits and gives it back however it ends.
     * With none free the caller parks in a FIFO per lane. No background caller is admitted while a foreground one is
     * parked, and background fills only the bound minus [reservedForUserSlots]. A parked waiter's lane is re-read at every
     * admission, so a promoted one may take a reserved slot at once. A lowered bound lets held permits finish. [awaitSlot]
     * alone takes no permit, so cheap calls stay unbounded. Take the permit first, then [awaitSlot]; never wait for a
     * second permit of the same budget while holding one.
     */
    suspend fun <T> withPermit(block: suspend () -> T): T {
        val priority = coroutineContext[Priority] ?: Priority.Background
        val waiter = PermitWaiter(isForeground = { priority.resolve() == Priority.Foreground })
        synchronized(permitLock) {
            if (waiter.isForeground()) foregroundWaiters.addLast(waiter) else backgroundWaiters.addLast(waiter)
            admitLocked()
        }
        // A promotion may open a free reserved slot: admit at once.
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

    // Under [permitLock]. A granted waiter is resumed by completing its deferred, never inline on this thread.
    private fun admitLocked() {
        promoteLaneFlipsLocked()
        while (true) {
            // The bound is re-read each pass so halving or restore applies at once.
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

    // Under [permitLock]: moves promoted background waiters to the tail of the foreground queue, keeping their order.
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

        /**
         * True when a token endpoint's [status] says nothing about the credential (408, 429, any 5xx such as a Cloudflare
         * 502). 400 (`invalid_grant`), 401 and 403 are rejections.
         */
        fun isTransientHttpStatus(status: Int): Boolean = status == 408 || status == 429 || status in 500..599

        /**
         * Whether an [IOException] is worth another attempt. Narrow on purpose: DNS failure and
         * [javax.net.ssl.SSLPeerUnverifiedException] / [javax.net.ssl.SSLHandshakeException] are misconfiguration.
         * Retriable: [java.net.SocketTimeoutException]; Apache5's `ConnectionClosedException` (closed mid-response, common on
         * DSM mod_dav under load and the OneDrive CDN edge); [java.net.SocketException]; and an [javax.net.ssl.SSLException]
         * saying `aborted` / `reset` / "Verbindung wurde" (German Windows RST). Messages are matched only in the socket and
         * SSL families: elsewhere the same words are often server text ("Session aborted").
         */
        fun isRetriableIoException(e: java.io.IOException): Boolean {
            if (e is java.net.SocketTimeoutException) return true
            // Matched by name so :app:core does not depend on httpclient5.
            if (e.javaClass.canonicalName == "org.apache.hc.core5.http.ConnectionClosedException") return true
            if (e is java.net.UnknownHostException) return false
            if (e is javax.net.ssl.SSLPeerUnverifiedException) return false
            if (e is javax.net.ssl.SSLHandshakeException) return false
            if (e is java.net.SocketException) return true
            if (e is javax.net.ssl.SSLException) return hasTransientSocketMessage(e.message)
            return false
        }

        /**
         * Whether a failed token refresh says nothing about the credential, so it is retried and the session not declared
         * expired. Reads the whole cause chain and knows the engine shapes: OkHttp reports an unresolved name as
         * [java.net.UnknownHostException] (CIO: `UnresolvedAddressException`), a connection closed before the answer as
         * `IOException("unexpected end of stream")` around [java.io.EOFException], a cut handshake as `SSLHandshakeException`
         * around one. Unlike [isRetriableIoException], a refresh must survive a DNS failure: a laptop reports it first after
         * waking. A certificate or protocol failure stays a failure.
         */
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

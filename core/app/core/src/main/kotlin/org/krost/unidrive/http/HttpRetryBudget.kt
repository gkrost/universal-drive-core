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
 * Throttle coordinator for one provider HTTP client. Each client owns its own instance (`InternxtApiService`
 * has two: `driveBudget` and `bridgeBudget`), tuned through the constructor; instances share no state.
 *
 * ## Retry policy the providers follow
 *
 * The per-status decision lives in each provider's own retry loop; this class coordinates the throttles
 * those loops report and classifies transient I/O failures ([isRetriableIoException]).
 *
 * | Class                  | Signal         | Retry? | Wait |
 * |------------------------|----------------|--------|------|
 * | Permanent client error | 4xx except 429 | No     | Fail fast |
 * | Throttle               | 429, 503       | Yes    | `Retry-After` ([parseRetryAfterHeader]) or the body hint, else exponential; each provider caps one wait |
 * | Server error           | 5xx            | Per provider: Internxt 500/502/503/504, S3 500/503, Graph and Dropbox 503 only | Exponential |
 * | Network error          | no status      | Per provider: Internxt's read loop retries; the Graph, Dropbox and S3 send loops do not (a write whose answer was lost may have taken effect) | Exponential, see [isRetriableIoException]; token refresh uses [isTransientTransportFailure], which also counts DNS failure |
 *
 * No client retries a 408 as a throttle. A provider that departs from the table says so where it retries.
 *
 * ## Coordination role
 *
 * Per-request retry handles 429/503 for one call at a time and does not brake the global request rate.
 * Without a shared brake, six download coroutines all hit 429, waited their own timers and resumed
 * together into the next storm.
 *
 * Three cross-request levers, plus a lane reservation:
 *
 *  1. **Circuit breaker.** When at least [stormThreshold] throttles (4 by default, never more than [maxConcurrency]) land inside [stormWindowMs],
 *     [awaitSlot] blocks new request starts until `max(retryAfter) x 1.2`, capped at
 *     [noThrottleWindowMs] (see [recordThrottle]), has elapsed. Requests already past [awaitSlot] run on.
 *  2. **Concurrency halving.** Each storm halves [currentConcurrency] once (floor 1); throttles within
 *     [stormWindowMs] of that cut do not halve again. It is the number of permits [withPermit] hands out;
 *     [awaitSlot] alone takes no permit.
 *  3. **Adaptive token bucket.** [awaitSlot] enforces a minimum gap between request starts so concurrent
 *     wake-ups do not re-burst. The gap is read from recent-throttle state at each call: no throttle in
 *     [noThrottleWindowMs] gives 0 ms; a recent throttle gives [minSpacingMs]; an open circuit, or within
 *     [postStormRecoveryMs] of closing, gives [stormSpacingMs].
 *  4. **Reserved user slots.** [reservedForUserSlots] of the bound can only be taken by [Priority.Foreground]
 *     callers, so slow background listings never occupy every permit. The default 0 reserves nothing.
 *
 * Recovery: every [recoveryCleanIntervalMs] without a throttle restores one permit, up to [maxConcurrency].
 *
 * The default clock is monotonic (`System.nanoTime()`): a wall-clock step (sleep resume, time sync) must not
 * stretch or shrink an open circuit. Tests inject their own clock.
 */
// LongParameterList: every knob is a distinct tuning parameter and every call site passes named arguments.
class HttpRetryBudget @Suppress("LongParameterList") constructor(
    private val maxConcurrency: Int,
    // Floored at 1 permit for the background lane, so a storm that halves the bound still leaves the poll one.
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

    // A budget of fewer than four permits could never reach four throttles in a window it can still use, so the
    // threshold never exceeds the bound: a 2-permit budget opens its circuit after two throttles, not four.
    private val stormThreshold: Int = minOf(stormThreshold, maxConcurrency).coerceAtLeast(1)

    private val recentThrottles = ConcurrentLinkedDeque<Long>()
    private val lastRetryAfterInWindowMs = AtomicLong(0)
    // [NOT_OPENED], not 0: the monotonic clock may be negative (System.nanoTime fixes no origin), so 0 is a real deadline.
    private val globalResumeAfter = AtomicLong(NOT_OPENED)
    private val concurrency = AtomicInteger(maxConcurrency)

    private val ioRetryCount = AtomicInteger(0)

    // Well below any real clock reading, so the first awaitSlot incurs no spurious minSpacingMs wait.
    private val nextAllowedStart = AtomicLong(Long.MIN_VALUE / 2)

    // Long.MIN_VALUE, not 0, for "never observed": a test clock starting at t=0 must not collide with a real event at t=0.
    private val lastThrottleEventMs = AtomicLong(Long.MIN_VALUE)
    private val lastRecoveryAtMs = AtomicLong(Long.MIN_VALUE)
    private val lastHalvingAtMs = AtomicLong(Long.MIN_VALUE)

    // Priority-lane watermark: background callers suspend in yieldWindowMs steps until no foreground slot was
    // claimed within the last yieldWindowMs. Strict priority: a saturated foreground starves background.
    // Long.MIN_VALUE = no foreground slot ever claimed.
    private val lastForegroundAdmissionMs = AtomicLong(Long.MIN_VALUE)
    private val yieldWindowMs: Long = minSpacingMs

    // Permits handed out and not yet returned. Mutated only under [permitLock]; [freeSlots] reads it lock-free.
    private val permitsHeld = AtomicInteger(0)

    // FIFO of [withPermit] waiters, one queue per lane, guarded by [permitLock]. A release or a concurrency
    // restore admits the head waiter directly, so no waiter loses its round to a later arrival of its lane.
    private val permitLock = Any()
    private val foregroundWaiters = ArrayDeque<PermitWaiter>()
    private val backgroundWaiters = ArrayDeque<PermitWaiter>()

    // [isForeground] reads the lane live, so a Promotable waiter promoted mid-wait joins the foreground queue
    // at the next admission pass without waking up.
    private class PermitWaiter(val isForeground: () -> Boolean) {
        val granted = CompletableDeferred<Unit>()

        // Set under [permitLock] when admission took a permit for this waiter: tells "granted, then cancelled" from "still queued".
        var admitted = false
    }

    /** Current target concurrency: the number of permits [withPermit] hands out. */
    fun currentConcurrency(): Int = concurrency.get()

    /**
     * The permits [withPermit] could still hand out now: [currentConcurrency] minus the ones held. Never
     * negative: a storm that shrinks the bound while permits are held reads as 0 until they come back.
     */
    fun freeSlots(): Int = (concurrency.get() - permitsHeld.get()).coerceAtLeast(0)

    /**
     * The slots of [currentConcurrency] a [Priority.Background] caller may not take now: the bound minus the share
     * [withPermit] gives that lane, so 0 at a storm's floor where the poll keeps its one permit.
     */
    // A property, not a function: the class is at its function limit.
    val reservedSlots: Int
        get() = concurrency.get().let { it - maxOf(1, it - reservedForUserSlots) }.coerceAtLeast(0)

    /**
     * Runs [block] holding one of the [currentConcurrency] permits and gives it back however [block] ends.
     * A caller that finds every permit taken parks in a FIFO queue per lane and is resumed by the next release
     * or concurrency restore. While a [Priority.Foreground] caller is parked, no [Priority.Background] caller
     * is admitted; the background lane fills only the bound minus [reservedForUserSlots]. A parked waiter's
     * lane is re-read at every admission pass, so a promoted [Priority.Promotable] waiter moves up at once and
     * may take a reserved slot. A storm that lowers the bound lets held permits finish and parked callers wait
     * for fewer than the new bound to be held. [awaitSlot] alone takes no permit, so cheap calls stay
     * unbounded. Take the permit first, then [awaitSlot]; never wait for a second permit of the same budget
     * while holding one.
     */
    suspend fun <T> withPermit(block: suspend () -> T): T {
        val priority = coroutineContext[Priority] ?: Priority.Background
        val waiter = PermitWaiter(isForeground = { priority.resolve() == Priority.Foreground })
        synchronized(permitLock) {
            if (waiter.isForeground()) foregroundWaiters.addLast(waiter) else backgroundWaiters.addLast(waiter)
            admitLocked()
        }
        // A promotion moves this waiter to the user lane, which may have a free reserved slot: admit at once.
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

    // Under [permitLock]: foreground first, up to the whole bound; background only while no foreground waiter
    // is parked, and never into the [reservedForUserSlots]. A granted waiter is resumed by completing its
    // deferred, never inline on this thread.
    private fun admitLocked() {
        promoteLaneFlipsLocked()
        while (true) {
            // The bound is re-read each pass so a storm's halving or a recovery's restore lands at once.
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

    // Under [permitLock]: moves background waiters whose lane flipped to foreground (promoted by InFlightDedup)
    // to the tail of the foreground queue, keeping their order.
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

    /** Time, in the budget's clock domain, until which new request starts pause; 0 while the circuit has never opened. */
    fun resumeAfterEpochMs(): Long = globalResumeAfter.get().let { if (it == NOT_OPENED) 0L else it }

    /** Records a throttle response; [retryAfterMs] is the server-hinted wait (`Retry-After` header or JSON body). */
    fun recordThrottle(retryAfterMs: Long) {
        val now = clock()
        lastThrottleEventMs.set(now)
        recentThrottles.addLast(now)
        pruneOldThrottles(now)
        lastRetryAfterInWindowMs.updateAndGet { maxOf(it, retryAfterMs) }

        if (recentThrottles.size >= stormThreshold) {
            val hint = lastRetryAfterInWindowMs.get().coerceAtLeast(minSpacingMs)
            // Capped at [noThrottleWindowMs]: the hint is clamped to one hour only where it is parsed, so
            // `hint x stormBackoffFactor` could pause every request start for over an hour. A server that meant
            // a longer pause sees traffic back sooner; the next storm halves concurrency again, so it degrades
            // instead of looping.
            val uncappedBackoffMs = (hint * stormBackoffFactor).toLong()
            val backoffMs = minOf(uncappedBackoffMs, noThrottleWindowMs)
            // A storm is one cut: only a throttle at least [stormWindowMs] after the last cut can halve again.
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

    /** Call on every clean (2xx) response so the budget can restore concurrency after a quiet period. */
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
            // A restored permit may admit a parked waiter at once; a halving never does, so recordThrottle needs no pass.
            synchronized(permitLock) { admitLocked() }
        }
    }

    /**
     * Blocks until the circuit is closed and the token bucket admits this caller; call it right before a
     * request. Reads [Priority] from the coroutine context (default [Priority.Background]) and delegates to
     * [awaitSlot].
     */
    suspend fun awaitSlot() {
        awaitSlot(currentPriority())
    }

    /**
     * Priority-aware variant of [awaitSlot]. [Priority.Foreground] callers jump ahead of background callers
     * parked in the yield loop, which wait until no foreground slot was claimed within [yieldWindowMs]
     * (strict priority: a saturated foreground starves background). Token-bucket spacing applies to both
     * lanes. [priority] is re-resolved on every loop iteration, so a [Priority.Promotable] promoted by
     * [InFlightDedup] leaves the background lane at once.
     */
    suspend fun awaitSlot(priority: Priority) {
        // 1. Circuit breaker: if open, wait out the global pause.
        while (true) {
            val resumeAt = globalResumeAfter.get()
            if (resumeAt == NOT_OPENED) break
            val now = clock()
            val circuitWait = resumeAt - now
            if (circuitWait <= 0) break
            delay(circuitWait)
        }
        // 2. Priority lanes: background yields to recent foreground admissions.
        while (priority.resolve() == Priority.Background) {
            val lastFg = lastForegroundAdmissionMs.get()
            val now = clock()
            if (lastFg == Long.MIN_VALUE) break
            val sinceFg = now - lastFg
            if (sinceFg >= yieldWindowMs) break
            delay(yieldWindowMs - sinceFg)
        }
        // 3. Adaptive token bucket: claim a slot at least currentSpacingMs() after the previous claim.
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

    /** Adaptive inter-request spacing, read at every [awaitSlot]; zero when no throttle is recent. Exposed for tests and diagnostics. */
    fun currentSpacingMs(): Long {
        val now = clock()
        val resumeAt = globalResumeAfter.get()
        val lastThrottle = lastThrottleEventMs.get()

        // Storm band: circuit open now, or within postStormRecoveryMs after it closed.
        val circuitEverOpened = resumeAt != NOT_OPENED
        val timeSinceResume = now - resumeAt // negative while circuit is open
        if (circuitEverOpened && timeSinceResume < postStormRecoveryMs) {
            return stormSpacingMs
        }

        // Quiet steady state: nothing to space out.
        if (lastThrottle == Long.MIN_VALUE || now - lastThrottle > noThrottleWindowMs) {
            return 0L
        }

        // A recent throttle but no storm: modest spacing to dampen concurrent wake-ups.
        return minSpacingMs
    }

    /** How many `IOException` retries were recorded since process start. */
    fun ioRetryCount(): Int = ioRetryCount.get()

    /** Call after a retry was logged, before the next attempt. Counts TCP-level failures only; unlike [recordThrottle] it does not touch concurrency. */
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
         * True when an HTTP [status] from a token endpoint says nothing about the credential: a request timeout
         * (408), a throttle (429) or any 5xx (such as a Cloudflare 502 in front of the endpoint). A 400
         * (`invalid_grant`), 401 and 403 are the rejections.
         */
        fun isTransientHttpStatus(status: Int): Boolean = status == 408 || status == 429 || status in 500..599

        /**
         * Classifies an [IOException] as worth another attempt versus terminal, for every provider. Narrow on
         * purpose: DNS failure ([java.net.UnknownHostException]), [javax.net.ssl.SSLPeerUnverifiedException]
         * and [javax.net.ssl.SSLHandshakeException] are misconfiguration and propagate.
         *
         * Retriable: [java.net.SocketTimeoutException]; Apache5's `ConnectionClosedException` (the server closed
         * the socket mid-response, common on DSM mod_dav under load and the OneDrive CDN edge);
         * [java.net.SocketException] ("Connection reset", "Broken pipe", the Windows RST family); and an
         * [javax.net.ssl.SSLException] whose message says `aborted` / `reset` / "Verbindung wurde" (German
         * Windows RST). Message text is matched only inside the socket and SSL families: on other
         * [IOException]s the same words are often server text ("Session aborted") and must not drive a retry.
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
         * Whether a token refresh that failed with [failure] says nothing about the credential: the network
         * failed, so the refresh is retried later and the session is not declared expired. Reads the whole cause
         * chain (the engine's exception wraps the JDK's) and knows the engine shapes: OkHttp reports an
         * unresolved name as [java.net.UnknownHostException] (CIO: `UnresolvedAddressException`), a connection
         * closed before the answer as an `IOException("unexpected end of stream")` around an
         * [java.io.EOFException], and a cut handshake as an `SSLHandshakeException` around one. Unlike
         * [isRetriableIoException], a refresh must survive a DNS failure: it is what a laptop reports first
         * after waking up. A certificate or protocol failure stays a failure.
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

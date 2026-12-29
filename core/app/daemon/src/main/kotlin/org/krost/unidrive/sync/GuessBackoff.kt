package org.krost.unidrive.sync

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory

/**
 * The growing delay after a wrong vault passphrase (gkrost/unidrive-cli#1046 item 1). One per daemon, shared by every verb
 * that checks the passphrase (`vault.unlock`, the `vault.internxt_password` verbs, the first `presence.enroll`), so a guesser
 * gains nothing by switching verbs or connections. The delay doubles per consecutive wrong guess from [firstDelayMs] up to
 * [MAX_DELAY_MS]; a right passphrase resets it. `presence.challenge` waits out what is left of the current delay before it
 * issues a nonce ([awaitQuiet]), since every enrollment attempt needs a fresh one. In memory only: a restart starts at zero.
 * The verbs check the passphrase [oneAtATime], so parallel guesses on several connections queue behind each other's delay.
 */
class GuessBackoff(
    private val firstDelayMs: Long = FIRST_DELAY_MS,
    private val delayFn: suspend (Long) -> Unit = { delay(it) },
    private val nowNanos: () -> Long = System::nanoTime,
) {
    private var failures = 0
    private var quietAtNanos = 0L
    private var served = true
    private val turn = Mutex()

    /**
     * One passphrase [check] at a time across the daemon, after the delay of the wrong guess before it: [check] calls [failed]
     * or [succeeded] itself, so a wrong guess holds the turn for its whole delay. A delay cut short (the guesser hung up) is
     * waited out here before the next check.
     */
    suspend fun <T> oneAtATime(check: suspend () -> T): T =
        turn.withLock {
            if (!synchronized(this) { served }) awaitQuiet()
            check()
        }

    /** A wrong passphrase for [verb]: one log line (never the passphrase), then the delay of this streak. */
    suspend fun failed(verb: String) {
        val count: Int
        val ms: Long
        synchronized(this) {
            if (failures < Int.MAX_VALUE) failures++
            count = failures
            ms = delayFor(count, firstDelayMs)
            quietAtNanos = nowNanos() + ms * NANOS_PER_MS
            served = false
        }
        log.warn("{}: wrong vault passphrase, {} in a row; the reply waits {} ms", verb, count, ms)
        delayFn(ms)
        synchronized(this) { served = true }
    }

    /** A right passphrase: the next wrong one starts at [firstDelayMs] again. */
    fun succeeded() {
        synchronized(this) { failures = 0 }
    }

    /** Waits until the delay of the last wrong guess has passed; no wait without one. */
    suspend fun awaitQuiet() {
        val ms = synchronized(this) { if (failures == 0) 0L else (quietAtNanos - nowNanos() + NANOS_PER_MS - 1) / NANOS_PER_MS }
        if (ms > 0) delayFn(ms)
    }

    companion object {
        private val log = LoggerFactory.getLogger(GuessBackoff::class.java)

        const val FIRST_DELAY_MS: Long = 250
        const val MAX_DELAY_MS: Long = 30_000
        private const val NANOS_PER_MS = 1_000_000L

        /** The delay after the [failures]-th wrong guess in a row: [first], doubled per further guess, at most [MAX_DELAY_MS]. */
        fun delayFor(
            failures: Int,
            first: Long = FIRST_DELAY_MS,
        ): Long {
            var ms = first.coerceAtMost(MAX_DELAY_MS)
            repeat(failures - 1) {
                if (ms == 0L || ms == MAX_DELAY_MS) return ms
                ms = (ms * 2).coerceAtMost(MAX_DELAY_MS)
            }
            return ms
        }
    }
}

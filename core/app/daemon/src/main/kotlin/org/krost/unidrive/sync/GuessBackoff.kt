package org.krost.unidrive.sync

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory

/**
 * Daemon-wide exponential backoff shared by all vault-passphrase checks (in memory only).
 * Serializes checks via [oneAtATime] so concurrent guesses cannot bypass the delay.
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

    /** Serializes [check]; if a prior wrong-guess delay was aborted early, waits it out first. */
    suspend fun <T> oneAtATime(check: suspend () -> T): T =
        turn.withLock {
            if (!synchronized(this) { served }) awaitQuiet()
            check()
        }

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

    fun succeeded() {
        synchronized(this) { failures = 0 }
    }

    suspend fun awaitQuiet() {
        val ms = synchronized(this) { if (failures == 0) 0L else (quietAtNanos - nowNanos() + NANOS_PER_MS - 1) / NANOS_PER_MS }
        if (ms > 0) delayFn(ms)
    }

    companion object {
        private val log = LoggerFactory.getLogger(GuessBackoff::class.java)

        const val FIRST_DELAY_MS: Long = 250
        const val MAX_DELAY_MS: Long = 30_000
        private const val NANOS_PER_MS = 1_000_000L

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

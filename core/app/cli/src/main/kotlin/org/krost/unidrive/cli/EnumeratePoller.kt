package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.EnumerateResult
import org.slf4j.LoggerFactory
import kotlin.random.Random

/**
 * The daemon's remote-change discovery (docs/dev/specs/mount-view-refresh-design.md §5): one coroutine on the
 * serve scope runs the enumerate path (`enumerateRemoteIntoState(reset=false)`) every [intervalMs] > 0 under
 * the shared in-flight guard. The notification channel is not reliable, so polling is on by default.
 *
 * - The first poll runs after [firstPollDelayMs], to catch up after a stop or outage.
 * - Skipped while [isBusy] (the reconcile does not hold the guard); waits while paused ([awaitResumed]).
 * - A failure or 429 backs off, growing with each consecutive failure up to [maxBackoffMs] (or the interval,
 *   when longer); [onNextAttempt] reports the next try. A pass that leaves `recoveryPending` backs off too,
 *   without the failed state: the next pass lists the whole drive again.
 * - [providerReachable] ends a back-off early; [wake] (a remote-change hint) ends a plain sleep early.
 * - While [pushHealthy] held for the whole last pass, the poll stretches to [pushSafetyIntervalMs].
 * - [afterTick] runs after a successful pass; the views ride the poll's cadence.
 */
// Each knob and seam is its own parameter for the virtual-time tests.
@Suppress("LongParameterList")
class EnumeratePoller(
    private val handler: EnumerateRpcHandler,
    private val intervalMs: Long,
    private val scope: CoroutineScope,
    // ±10% per sleep, so profiles do not poll together.
    private val jitter: (Long) -> Long = { base ->
        val span = (base / 10).coerceAtLeast(1)
        base - span + Random.nextLong(2 * span + 1)
    },
    private val backoffMultiplier: Long = DEFAULT_BACKOFF_MULTIPLIER,
    private val maxBackoffMs: Long = DEFAULT_MAX_BACKOFF_MS,
    private val clock: () -> Long = System::currentTimeMillis,
    private val onNextAttempt: (epochMs: Long?) -> Unit = {},
    // Failures on record at start (SyncEngine.ENUMERATE_FAILURE_STREAK_KEY): the first sleep is escalated, so a
    // restart into a known-bad remote does not re-run the doomed cycle at once.
    private val consecutiveFailuresAtStart: Int = 0,
    // First poll's delay without a failure streak; 0 = at once, else jittered.
    private val firstPollDelayMs: Long = 0,
    // True while a refresh works the state database; the tick is skipped.
    private val isBusy: () -> Boolean = { false },
    // Returns at once unless paused, so the poll runs the moment a pause ends.
    private val awaitResumed: suspend () -> Unit = {},
    // Quiet window after a hint (the mirror's wake listener uses 2 s too).
    private val hintQuietMs: Long = DEFAULT_HINT_QUIET_MS,
    // After a successful pass. A throw counts as a tick error, so the hook contains its own failures.
    private val afterTick: suspend () -> Unit = {},
    // True while the provider's push channel is connected.
    private val pushHealthy: () -> Boolean = { false },
    private val pushSafetyIntervalMs: Long = DEFAULT_PUSH_SAFETY_INTERVAL_MS,
) {
    private val log = LoggerFactory.getLogger(EnumeratePoller::class.java)

    // Never shorter than the plain interval, else a failure would poll sooner than a success.
    private val backoffCapMs = maxOf(maxBackoffMs, intervalMs)

    // Conflated: signals during one sleep count once.
    private val reachable = Channel<Unit>(Channel.CONFLATED)

    // Conflated: likewise for hints.
    private val hints = Channel<Unit>(Channel.CONFLATED)

    /** The provider answered (a transfer succeeded): cuts a back-off short, never to more than one poll per interval. */
    fun providerReachable() {
        reachable.trySend(Unit)
    }

    /**
     * A remote-change hint: ends a plain sleep after [hintQuietMs] of quiet, never later than the scheduled poll,
     * through the same pause gate and guard; a skipped run is retried. Does not cut a back-off short. Callable from
     * any thread.
     */
    fun wake() {
        hints.trySend(Unit)
    }

    fun start() {
        if (intervalMs <= 0) return
        log.info("auto-poll enabled: enumerate every ${intervalMs}ms (±10% jitter)")
        scope.launch {
            var nextMs = intervalMs
            repeat(consecutiveFailuresAtStart.coerceAtMost(8)) {
                nextMs = (nextMs * backoffMultiplier).coerceAtMost(backoffCapMs)
            }
            if (nextMs != intervalMs) {
                log.warn("auto-poll: starting at escalated backoff ${nextMs}ms ($consecutiveFailuresAtStart prior failure(s))")
            }
            // Reported like a post-failure schedule.
            var afterFailure = consecutiveFailuresAtStart > 0
            // The catch-up poll.
            var firstSleepMs: Long? = if (afterFailure) null else firstPollDelayMs.coerceAtLeast(0)
            // Only a plain sleep ends early on a hint.
            var hintsMayWake = !afterFailure
            // The safety interval follows a pass with the channel up throughout.
            var pushCovers = false
            while (true) {
                try {
                    val sleepMs = firstSleepMs?.let { if (it > 0) jitter(it) else 0L } ?: jitter(if (pushCovers) maxOf(nextMs, pushSafetyIntervalMs) else nextMs)
                    firstSleepMs = null
                    var hinted = false
                    if (afterFailure) {
                        onNextAttempt(clock() + sleepMs)
                        sleepInBackoff(sleepMs)
                    } else if (sleepMs > 0) {
                        if (pushCovers) {
                            hinted = sleepWhilePushUp(sleepMs)
                        } else if (hintsMayWake) {
                            hinted = sleepUntilTickOrHint(sleepMs)
                        } else {
                            delay(sleepMs)
                        }
                    }
                    onNextAttempt(null)
                    awaitResumed()
                    // Hints before this run are covered by it.
                    hints.tryReceive()
                    val pushUpBefore = pushHealthy()
                    val result = runOnce(hinted)
                    if (result?.ok == true) afterTick()
                    // Busy: the hint is kept and the run retried.
                    if (hinted && result == null) hints.trySend(Unit)
                    afterFailure = result != null && !result.ok
                    hintsMayWake = result == null || (result.ok && !result.recoveryPending)
                    // Only a pass that began and ended with the channel up covers what it could have missed.
                    val covered = result != null && result.ok && !result.recoveryPending && pushUpBefore && pushHealthy()
                    if (covered != pushCovers) {
                        if (covered) log.info("auto-poll: the push channel is up; the poll stretches to a safety poll every ${pushSafetyIntervalMs}ms")
                        else log.info("auto-poll: the push channel is not covering the poll; polling every ${intervalMs}ms")
                    }
                    pushCovers = covered
                    nextMs = nextSleepAfter(result, nextMs)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(log, "auto-poll: tick error; backing off ({})", e.nameAndStatus(), LogPath.atDebug(e))
                    afterFailure = true
                    hintsMayWake = false
                    pushCovers = false
                    nextMs = (nextMs * backoffMultiplier).coerceAtMost(backoffCapMs)
                }
            }
        }
    }

    private suspend fun runOnce(hinted: Boolean): EnumerateResult? {
        if (isBusy()) return null
        if (hinted && !handler.isInFlight()) log.info("remote change hint: enumerate")
        return handler.runGuarded(reset = false)
    }

    private fun nextSleepAfter(
        result: EnumerateResult?,
        nextMs: Long,
    ): Long =
        when {
            result == null -> intervalMs // busy: another enumerate or a refresh held the profile, skip
            // A listing takes minutes on a large drive: it must not restart one plain interval later, so back off. A pass
            // that ends the recovery returns to the plain interval.
            result.ok && result.recoveryPending -> {
                val backed = (nextMs * backoffMultiplier).coerceAtMost(backoffCapMs)
                log.warn("auto-poll: the next scan lists the whole drive again (the last scan was incomplete, or a bulk deletion it held back needs a second full listing); backing off to ${backed}ms")
                backed
            }
            result.ok -> intervalMs
            else -> {
                val backed = (nextMs * backoffMultiplier).coerceAtMost(backoffCapMs)
                LogPath.warn(log, "auto-poll: enumerate failed ({}); backing off to ${backed}ms", LogPath.atDebug(result.error))
                backed
            }
        }

    // Slept in slices of one interval, so a dropped channel restores the plain cadence within one.
    private suspend fun sleepWhilePushUp(sleepMs: Long): Boolean {
        var left = sleepMs
        while (left > 0) {
            val slice = minOf(left, intervalMs)
            if (sleepUntilTickOrHint(slice)) return true
            left -= slice
            if (!pushHealthy()) return false
        }
        return false
    }

    // A plain sleep a hint ends early, the quiet window included in the scheduled time. True when a hint ended it.
    private suspend fun sleepUntilTickOrHint(sleepMs: Long): Boolean {
        var hinted = false
        withTimeoutOrNull(sleepMs) {
            hints.receive()
            hinted = true
            while (withTimeoutOrNull(hintQuietMs) { hints.receive() } != null) {
                // another hint: the window starts again
            }
        }
        return hinted
    }

    // A back-off [providerReachable] shortens to one interval after the failed attempt; earlier signals are
    // dropped, they predate the failure.
    private suspend fun sleepInBackoff(sleepMs: Long) {
        reachable.tryReceive()
        val startedAt = clock()
        val signalled = withTimeoutOrNull(sleepMs) { reachable.receive() } != null
        if (!signalled) return
        val remainingMs = startedAt + intervalMs - clock()
        log.info("auto-poll: the provider answers again; next poll in ${remainingMs.coerceAtLeast(0)}ms instead of the back-off")
        if (remainingMs > 0) {
            onNextAttempt(clock() + remainingMs)
            delay(remainingMs)
        }
    }

    companion object {
        const val DEFAULT_BACKOFF_MULTIPLIER: Long = 4
        const val DEFAULT_MAX_BACKOFF_MS: Long = 600_000
        const val DEFAULT_HINT_QUIET_MS: Long = 2_000
        const val DEFAULT_PUSH_SAFETY_INTERVAL_MS: Long = 600_000

        private val DURATION_REGEX = Regex("^(\\d+)(ms|s|m|h)?$")

        /** `--poll-interval`, else `daemon_poll_seconds` (default 60); 0 = off. */
        fun effectiveIntervalMs(
            cliValue: String?,
            configSeconds: Int,
        ): Long = cliValue?.let { parseIntervalMs(it) } ?: (configSeconds.coerceAtLeast(0) * 1_000L)

        /** Bare seconds or `ms`/`s`/`m`/`h`; `0` = off. Throws IllegalArgumentException when malformed. */
        fun parseIntervalMs(raw: String): Long {
            val m = DURATION_REGEX.matchEntire(raw.trim())
                ?: throw IllegalArgumentException("invalid --poll-interval '$raw' (use e.g. 0, 60s, 5m)")
            val tooLarge = { IllegalArgumentException("invalid --poll-interval '$raw' (too large)") }
            val n = m.groupValues[1].toLongOrNull() ?: throw tooLarge()
            val unitMs =
                when (m.groupValues[2]) {
                    "ms" -> 1L
                    "", "s" -> 1_000L
                    "m" -> 60_000L
                    "h" -> 3_600_000L
                    else -> throw IllegalArgumentException("invalid --poll-interval unit in '$raw'")
                }
            return try {
                Math.multiplyExact(n, unitMs)
            } catch (_: ArithmeticException) {
                throw tooLarge()
            }
        }
    }
}

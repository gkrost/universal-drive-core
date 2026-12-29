package org.krost.unidrive.sync

/**
 * gkrost/unidrive-cli#1081: how long the reader of an idle IPC connection sleeps before it re-runs its timeout checks. It
 * sleeps for what the timeout has left, so an idle connection is woken by an event (data, a close) or by its timeout and
 * never in between; null means it has no timeout and sleeps until an event.
 */
internal object IpcIdleRecheck {
    /** A server on an injected clock (a test) moves time without a signal, so its readers look again this often. */
    const val INJECTED_CLOCK_CAP_MS = 1_000L

    /**
     * A connection that holds something (a subscription, an open handle) is not closed once its idle time is up, and the
     * hold can end without a signal to the reader: it looks again after this long, so such a connection is closed this
     * long after its hold ended at most.
     */
    const val HOLD_RECHECK_MS = 30_000L

    /**
     * The sleep the idle timeout allows: null for none (no timeout, or [exempt]); the time left until the timeout; once the
     * time is up and [holds] says the connection holds something, [HOLD_RECHECK_MS]. [holds] is asked only then.
     */
    fun idleDelayMs(
        idleTimeoutMs: Long,
        sinceLastRequestMs: Long,
        exempt: Boolean,
        holds: () -> Boolean,
        injectedClock: Boolean,
    ): Long? {
        if (idleTimeoutMs <= 0 || exempt) return null
        val left = idleTimeoutMs - sinceLastRequestMs
        val delay = if (left > 0 || !holds()) left.coerceAtLeast(1L) else HOLD_RECHECK_MS
        return if (injectedClock) minOf(delay, INJECTED_CLOCK_CAP_MS) else delay
    }

    /** The shorter of the two, or the one there is. */
    fun delayMs(
        handshakeMs: Long?,
        idleMs: Long?,
    ): Long? = if (handshakeMs != null && idleMs != null) minOf(handshakeMs, idleMs) else handshakeMs ?: idleMs
}

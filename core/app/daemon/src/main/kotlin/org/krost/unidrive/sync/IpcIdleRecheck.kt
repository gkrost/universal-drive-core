package org.krost.unidrive.sync

/** Computes how long an idle IPC reader may sleep before re-checking timeouts; null means no timeout. */
internal object IpcIdleRecheck {
    const val INJECTED_CLOCK_CAP_MS = 1_000L

    // Holds (subscriptions, open handles) can clear without waking the reader, so recheck periodically after expiry.
    const val HOLD_RECHECK_MS = 30_000L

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

    fun delayMs(
        handshakeMs: Long?,
        idleMs: Long?,
    ): Long? = if (handshakeMs != null && idleMs != null) minOf(handshakeMs, idleMs) else handshakeMs ?: idleMs
}

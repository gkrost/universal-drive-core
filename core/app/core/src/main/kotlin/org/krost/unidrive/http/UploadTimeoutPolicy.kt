package org.krost.unidrive.http

/**
 * Size-adaptive request timeouts for data-plane uploads (and downloads of known size): a flat 10 minutes would kill a
 * moving 5 GiB PUT at 1 MB/s.
 * `SOCKET_TIMEOUT_MS` is read-idle: during a PUT to a peer silent until the response it fires however fast the body
 * flows, and over TLS Ktor reports "the server prematurely closed the connection" (every observed cut landed within
 * ~1.5 s of the limit). So a watchable body runs under [withUploadWatchdog] and the engine's timeouts are only the
 * outer net ([computeWatchedOuterLimitMs]).
 */
public object UploadTimeoutPolicy {
    /** Equals `HttpDefaults.REQUEST_TIMEOUT_MS`, so small files see no change. */
    public const val DEFAULT_FLOOR_MS: Long = 600_000L

    /** 50 KiB/s: catches a slow-loris write, rides out dips. */
    public const val DEFAULT_MIN_THROUGHPUT_BYTES_PER_SECOND: Long = 50L * 1024

    /** Never below [floorMs]. A non-positive throughput opts out: [Long.MAX_VALUE]. */
    public fun computeRequestTimeoutMs(
        fileSize: Long,
        floorMs: Long = DEFAULT_FLOOR_MS,
        minThroughputBytesPerSecond: Long = DEFAULT_MIN_THROUGHPUT_BYTES_PER_SECOND,
    ): Long {
        if (minThroughputBytesPerSecond <= 0L) return Long.MAX_VALUE
        if (fileSize <= 0L) return floorMs

        val seconds =
            fileSize / minThroughputBytesPerSecond +
                if (fileSize % minThroughputBytesPerSecond > 0L) 1L else 0L

        // Clamp so the *1000 cannot overflow.
        if (seconds > Long.MAX_VALUE / 1000L) return Long.MAX_VALUE
        return maxOf(floorMs, seconds * 1000L)
    }

    /**
     * Idle window of [withUploadWatchdog]: long enough for a Wi-Fi roam or TCP backoff. The channel drains in steps of up
     * to 1 MiB (Ktor's CHANNEL_MAX_SIZE), 102 s at 10 KiB/s, inside the window.
     */
    public const val UPLOAD_IDLE_WINDOW_MS: Long = 120_000L

    /** Least time for the server to answer after the last body byte. */
    public const val RESPONSE_WAIT_FLOOR_MS: Long = 300_000L

    /** Assumed rate at which the server stores what it received. */
    public const val RESPONSE_WAIT_MIN_THROUGHPUT_BYTES_PER_SECOND: Long = 10L * 1024 * 1024

    /** The larger of [floorMs] and the size at the throughput above. */
    public fun computeResponseWaitMs(
        fileSize: Long,
        floorMs: Long = RESPONSE_WAIT_FLOOR_MS,
    ): Long = computeRequestTimeoutMs(fileSize, floorMs, RESPONSE_WAIT_MIN_THROUGHPUT_BYTES_PER_SECOND)

    /**
     * The engine's socket and request timeout for a watched upload. The read-idle timer runs from request start, so it
     * must not fire before the watchdog can: body time plus one idle window and the response wait.
     */
    public fun computeWatchedOuterLimitMs(
        fileSize: Long,
        minThroughputBytesPerSecond: Long,
        idleWindowMs: Long,
        responseWaitMs: Long,
    ): Long {
        val body = computeRequestTimeoutMs(fileSize, DEFAULT_FLOOR_MS, minThroughputBytesPerSecond)
        val sum = body + idleWindowMs + responseWaitMs
        // An opted-out bound stays unbounded.
        return if (sum < body) Long.MAX_VALUE else sum
    }

    /**
     * True when an IOException surfaced at about the socket limit (5 % slack), so it was almost certainly our read-idle
     * timer, not the server. A real close that early only changes log wording.
     */
    public fun isSocketWatchdogCut(elapsedMs: Long, socketTimeoutMs: Long): Boolean =
        elapsedMs >= socketTimeoutMs * 95L / 100L
}

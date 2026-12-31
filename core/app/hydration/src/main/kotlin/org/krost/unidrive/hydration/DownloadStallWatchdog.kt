package org.krost.unidrive.hydration

import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory

/**
 * The no-progress limit of a hydration download. An attempt whose staged bytes do not change for [timeoutMs] is
 * abandoned and restarted, up to [attempts]; then [DownloadStalledException]. A download that keeps writing is never
 * cut: a wall-clock budget by size fails slow lines and lets fast stuck ones hang. The clock starts once the budget
 * permit is held. 0 or less runs unwatched (tests on virtual time).
 */
class DownloadStallWatchdog(
    @Volatile var timeoutMs: Long = DEFAULT_TIMEOUT_MS,
    private val attempts: Int = DEFAULT_ATTEMPTS,
) {
    private val log = LoggerFactory.getLogger(DownloadStallWatchdog::class.java)

    private val pollMs: Long get() = (timeoutMs / POLLS_PER_TIMEOUT).coerceIn(1L, MAX_POLL_MS)

    /** [abandoned] runs before each retry. */
    suspend fun <T> run(
        path: String,
        bytesStaged: () -> Long,
        abandoned: () -> Unit = {},
        attempt: suspend () -> T,
    ): T {
        if (timeoutMs <= 0) return attempt()
        var n = 1
        while (true) {
            try {
                return watched(bytesStaged, attempt)
            } catch (e: DownloadStalledException) {
                abandoned()
                if (n >= attempts) throw e
                log.warn("download of {} made no progress for {} s; abandoned and started again (attempt {} of {})", LogPath.of(path), timeoutMs / 1000, n + 1, attempts)
                log.debug("download of {} made no progress for {} s; abandoned and started again (attempt {} of {})", path, timeoutMs / 1000, n + 1, attempts)
                n++
            }
        }
    }

    private suspend fun <T> watched(
        bytesStaged: () -> Long,
        attempt: suspend () -> T,
    ): T =
        coroutineScope {
            val limit = timeoutMs
            val poll = pollMs
            // A plain failure of this scope, not a cancellation of the caller.
            val watcher = launch {
                var last = bytesStaged()
                var idleMs = 0L
                while (true) {
                    delay(poll)
                    val now = bytesStaged()
                    if (now != last) {
                        last = now
                        idleMs = 0L
                    } else {
                        idleMs += poll
                        if (idleMs >= limit) throw DownloadStalledException("no byte progress for ${limit / 1000} s (download stall watchdog)")
                    }
                }
            }
            try {
                attempt()
            } finally {
                watcher.cancel()
            }
        }

    companion object {
        /** For a profile without `download_stall_timeout`. */
        const val DEFAULT_TIMEOUT_MS: Long = 10L * 60 * 1000

        /** In all, before the read fails. */
        const val DEFAULT_ATTEMPTS: Int = 3

        private const val POLLS_PER_TIMEOUT = 10L
        private const val MAX_POLL_MS = 10_000L
    }
}

/**
 * No byte progress on every attempt. Not permanent: the next open tries again.
 */
class DownloadStalledException(message: String) : java.io.IOException(message)

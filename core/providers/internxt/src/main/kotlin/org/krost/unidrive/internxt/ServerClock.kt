package org.krost.unidrive.internxt

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

/**
 * The server's clock from the newest answer, advanced by the monotonic clock, so a later correction of the client's wall
 * clock does not move it (an offset to the wall clock would carry the correction into every cursor).
 */
internal class ServerClock(
    private val monotonicNanos: () -> Long = System::nanoTime,
) {
    private class Seen(
        val server: Instant,
        val atNanos: Long,
    )

    private val seen = AtomicReference<Seen?>(null)

    fun observe(server: Instant) = seen.set(Seen(server, monotonicNanos()))

        /** Null while no answer has carried a time. */
    fun nowOrNull(): Instant? = seen.get()?.let { it.server.plusNanos(monotonicNanos() - it.atNanos) }
}
